// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Only a mount snapshot can create a read-through operator. Clients and
//! workers construct this handle independently and reuse it until remount.
use crate::{UfsFileSystem, UfsReader};
use curvine_client_core::block::read_through::ReadFailure;
use curvine_config::read_through::{EligibleMount, PinnedReader, PinnedSource, ReadObject};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Reader};
use curvine_io::DataSlice;
use curvine_model::FileStatus;
use std::sync::Arc;

struct Snapshot {
    mount: EligibleMount,
    generation: u64,
    fs: UfsFileSystem,
}

#[derive(Clone)]
pub struct ReadThroughSource(Arc<Snapshot>);

pub struct BoundReader {
    source: ReadThroughSource,
    reader: UfsReader,
}

fn invalid() -> FsError {
    FsError::invalid_argument("invalid read-through source")
}

pub(super) fn source_failure(error: &FsError) -> ReadFailure {
    match error {
        FsError::Expired(_) | FsError::FileNotFound(_) => ReadFailure::SourceChanged,
        FsError::IO(e) if e.source.kind() == std::io::ErrorKind::PermissionDenied => {
            ReadFailure::Denied
        }
        _ => ReadFailure::SourceError,
    }
}

impl ReadThroughSource {
    pub fn new(mount: EligibleMount, generation: u64) -> FsResult<Self> {
        let m = mount.info();
        let root = Path::new(&m.ufs_path)?;
        let validation: FsResult<()> = match root.scheme() {
            #[cfg(any(test, feature = "test-util"))]
            Some("file") => Ok(()),
            #[cfg(feature = "opendal")]
            Some(_) => curvine_ufs_opendal::OpendalFileSystem::validate_read_through_source(
                &root,
                &m.properties,
            ),
            _ => Err(invalid()),
        };
        validation?;
        let fs = UfsFileSystem::with_mount(m)?;
        Ok(Self(Arc::new(Snapshot {
            mount,
            generation,
            fs,
        })))
    }

    /// Check a reused source against the client's current trusted view before HEAD.
    pub async fn open_for(
        &self,
        mount: &EligibleMount,
        generation: u64,
        target: &str,
    ) -> Result<BoundReader, ReadFailure> {
        let (origin, epoch) = self.origin();
        if epoch != generation {
            return Err(ReadFailure::Stale);
        }
        if origin.info().mount_id != mount.info().mount_id
            || origin.fingerprint() != mount.fingerprint()
        {
            return Err(ReadFailure::Denied);
        }
        self.open(target).await.map_err(|err| source_failure(&err))
    }

    async fn open_inner(&self, path: &Path) -> FsResult<UfsReader> {
        match (&self.0.fs, path) {
            #[cfg(feature = "opendal")]
            (UfsFileSystem::Opendal(fs), path) => {
                fs.open_read_through(path).await.map(UfsReader::Opendal)
            }
            #[cfg(any(test, feature = "test-util"))]
            (UfsFileSystem::Local(_), path) => self.0.fs.open_ufs(path).await,
            #[allow(unreachable_patterns)]
            _ => Err(invalid()),
        }
    }
}

impl PinnedSource for ReadThroughSource {
    type Reader = BoundReader;
    fn origin(&self) -> (&EligibleMount, u64) {
        (&self.0.mount, self.0.generation)
    }
    async fn open(&self, target: &str) -> FsResult<BoundReader> {
        let path = self.0.mount.source_path(target).ok_or_else(invalid)?;
        let reader = self.open_inner(&path).await?;
        Ok(BoundReader {
            source: self.clone(),
            reader,
        })
    }
}

impl BoundReader {
    #[cfg(feature = "read-through-poc")]
    pub(super) fn into_reader(self) -> UfsReader {
        self.reader
    }

    #[cfg(feature = "read-through-poc")]
    pub(super) fn set_source(&mut self, source: curvine_fs_api::UfsReadSource) {
        self.reader.set_ufs_source(source);
    }

    /// Use the first HEAD for the client plan. Do not issue a second stat here.
    pub fn object(&self, target: &str) -> FsResult<ReadObject> {
        let (mount, generation) = self.origin();
        let object = ReadObject::resolve(
            mount,
            generation,
            target,
            self.len(),
            self.opened_etag().ok_or_else(invalid)?,
        )
        .ok_or_else(invalid)?;
        if !object.matches(mount, generation, self) {
            return Err(invalid());
        }
        Ok(object)
    }
}

impl PinnedReader for BoundReader {
    fn origin(&self) -> (&EligibleMount, u64) {
        self.source.origin()
    }
    fn opened_etag(&self) -> Option<&str> {
        match &self.reader {
            #[cfg(feature = "opendal")]
            UfsReader::Opendal(r) => r.pinned_etag(),
            #[cfg(any(test, feature = "test-util"))]
            UfsReader::Local(_) => Some("\"fixture\""),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }
}

impl Reader for BoundReader {
    fn status(&self) -> &FileStatus {
        self.reader.status()
    }
    fn path(&self) -> &Path {
        self.reader.path()
    }
    fn len(&self) -> i64 {
        self.reader.len()
    }
    fn chunk_mut(&mut self) -> &mut DataSlice {
        self.reader.chunk_mut()
    }
    fn chunk_size(&self) -> usize {
        self.reader.chunk_size()
    }
    fn pos(&self) -> i64 {
        self.reader.pos()
    }
    fn pos_mut(&mut self) -> &mut i64 {
        self.reader.pos_mut()
    }
    async fn read_chunk0(&mut self) -> FsResult<DataSlice> {
        self.reader.read_chunk0().await
    }
    async fn seek(&mut self, pos: i64) -> FsResult<()> {
        self.reader.seek(pos).await
    }
    async fn complete(&mut self) -> FsResult<()> {
        self.reader.complete().await
    }
}
