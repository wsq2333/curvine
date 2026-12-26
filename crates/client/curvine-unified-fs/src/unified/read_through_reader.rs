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

//! Explicit reader construction only. UnifiedFileSystem::open is unchanged.
//! Requires a pinned, immutable, non-reused object and independent direct access.
use crate::{
    read_probe::{Probe, ProbeGate},
    UfsReader,
};
use curvine_client_core::block::read_through::{ReadChannel, ReadFailure};
use curvine_config::read_through::{EligibleMount, PinnedReader, ReadObject, Route};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Reader};
use curvine_io::DataSlice;
use curvine_model::FileStatus;
use std::{
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

impl PinnedReader for UfsReader {
    fn opened_etag(&self) -> Option<&str> {
        match self {
            #[cfg(feature = "opendal")]
            Self::Opendal(r) => r.pinned_etag(),
            // Only the immutable local fixture has a synthetic identity.
            #[cfg(any(test, feature = "test-util"))]
            Self::Local(_) => Some("\"fixture\""),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }
}

pub struct ReadPlan {
    pub mount: EligibleMount,
    pub object: ReadObject,
    pub generation: u64,
    pub peer_supported: bool,
    pub probes: Arc<ProbeGate>,
    pub acquire_timeout: Duration,
}

pub struct ReadThroughReader<F> {
    direct: UfsReader,
    plan: ReadPlan,
    acquire: Option<F>,
    probe: Option<Probe>,
    channel: Option<ReadChannel>,
    pos: i64,
    chunk: DataSlice,
    failure: Option<ReadFailure>,
    direct_only: bool,
    served: i64,
}

impl<F> ReadThroughReader<F> {
    /// The acquisition future must be lazy and bound to this mounted source.
    pub fn new(direct: UfsReader, plan: ReadPlan, acquire: F) -> Self {
        let failed = !plan.object.matches(&plan.mount, plan.generation, &direct);
        Self {
            direct,
            plan,
            acquire: Some(acquire),
            probe: None,
            channel: None,
            pos: 0,
            chunk: DataSlice::Empty,
            failure: failed.then_some(ReadFailure::Invalid),
            direct_only: false,
            served: 0,
        }
    }

    /// Hit requests a cache lookup. Stale requires a new plan. Neither is a bypass.
    pub fn failure(&self) -> Option<ReadFailure> {
        self.failure
    }

    pub fn proxy_bytes(&self) -> i64 {
        self.served
    }

    pub fn into_idle(self) -> Option<curvine_client_core::block::read_through::ReadChannel> {
        self.channel
    }

    fn bypass(&mut self) {
        self.direct_only = true;
        self.acquire = None;
        self.channel = None;
        self.probe = None;
    }

    fn fail(&mut self, reason: ReadFailure) -> FsResult<()> {
        if reason == ReadFailure::Busy {
            if let Some(probe) = self.probe.take() {
                probe.busy(Instant::now(), Duration::from_millis(20))
            }
        }
        self.bypass();
        if !matches!(reason, ReadFailure::Busy | ReadFailure::Unavailable) {
            self.failure = Some(reason);
            return Err(FsError::common(format!(
                "read-through terminated ({reason:?})"
            )));
        }
        Ok(())
    }
}

impl<F: Future<Output = Result<ReadChannel, ReadFailure>>> Reader for ReadThroughReader<F> {
    fn status(&self) -> &FileStatus {
        self.direct.status()
    }
    fn path(&self) -> &Path {
        self.direct.path()
    }
    fn len(&self) -> i64 {
        self.direct.len()
    }
    fn chunk_mut(&mut self) -> &mut DataSlice {
        &mut self.chunk
    }
    fn chunk_size(&self) -> usize {
        self.direct.chunk_size().max(1)
    }
    fn pos(&self) -> i64 {
        self.pos
    }
    fn pos_mut(&mut self) -> &mut i64 {
        &mut self.pos
    }

    async fn read_chunk0(&mut self) -> FsResult<DataSlice> {
        if self.failure.is_some() {
            return Err(FsError::common("read-through handle rejected"));
        }
        if self.pos == self.len() {
            return Ok(DataSlice::Empty);
        }
        if let Some(acquire) = self.acquire.take() {
            let p = &self.plan;
            if p.mount.route(self.len(), self.pos, p.peer_supported) != Route::Proxy {
                self.bypass();
            } else if let Some(probe) = p
                .probes
                .try_start(p.object.target().to_owned(), Instant::now())
            {
                self.probe = Some(probe);
                // An interrupted authorization must never turn into a silent
                // bypass on the next read.
                self.failure = Some(ReadFailure::Invalid);
                let result = tokio::time::timeout(p.acquire_timeout, acquire).await;
                self.failure = None;
                match result {
                    Ok(Ok(ch)) if ch.object() == &p.object && ch.offset() == 0 => {
                        self.channel = Some(ch)
                    }
                    Ok(Ok(_)) => self.fail(ReadFailure::Invalid)?,
                    Ok(Err(e)) => self.fail(e)?,
                    Err(_) => self.fail(ReadFailure::Unavailable)?,
                }
            } else {
                self.bypass()
            }
        }
        if let Some(ch) = &mut self.channel {
            self.failure = Some(ReadFailure::Invalid);
            let result = ch.next_frame().await;
            self.failure = None;
            match result {
                Ok(chunk) => {
                    self.served += chunk.len() as i64;
                    return Ok(chunk);
                }
                Err(e) => self.fail(e)?,
            }
        }
        // Reposition using delivered bytes, not bytes prefetched by the proxy.
        // A failed seek is terminal for this attempt.
        if !self.direct_only {
            return Err(FsError::common("read-through session lost"));
        }
        // Cancellation and a failed direct retry both poison the handle.
        self.failure = Some(ReadFailure::SourceError);
        self.direct.seek(self.pos).await?;
        let chunk = self.direct.async_read(None).await.inspect_err(|err| {
            self.failure = Some(match err {
                FsError::Expired(_) | FsError::FileNotFound(_) => ReadFailure::SourceChanged,
                FsError::IO(e) if e.source.kind() == std::io::ErrorKind::PermissionDenied => {
                    ReadFailure::Denied
                }
                _ => ReadFailure::SourceError,
            });
        })?;
        if chunk.is_empty() && self.pos < self.len() {
            return Err(FsError::common("short direct read"));
        }
        self.failure = None;
        Ok(chunk)
    }

    async fn seek(&mut self, pos: i64) -> FsResult<()> {
        if pos < 0 || pos > self.len() {
            return Err(FsError::invalid_argument("read offset out of range"));
        }
        if pos != self.pos {
            self.chunk = DataSlice::Empty;
            self.bypass();
            self.pos = pos;
        }
        Ok(())
    }

    async fn complete(&mut self) -> FsResult<()> {
        let close = if let Some(ch) = &mut self.channel {
            match ch.close().await {
                Err(reason) => self.fail(reason),
                Ok(()) => Ok(()),
            }
        } else {
            Ok(())
        };
        self.probe = None;
        self.acquire = None;
        self.failure.get_or_insert(ReadFailure::Invalid);
        self.chunk = DataSlice::Empty;
        let direct = self.direct.complete().await;
        close.and(direct)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UfsFileSystem;
    use curvine_config::{read_through::ReadPolicy, MasterConf};
    use curvine_model::{MountInfo, Provider};
    #[tokio::test]
    async fn read_through_lazy_seek_busy_and_denied() {
        let dir = std::env::temp_dir().join(curvine_runtime::common::Utils::uuid());
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("a"), b"abcdef").unwrap();
        let path = Path::new(format!("file://{}/a", dir.display())).unwrap();
        let fs = UfsFileSystem::new(&path, Default::default(), None).unwrap();
        let mount = ReadPolicy {
            enabled: true,
            immutable: true,
            direct_ufs: true,
        }
        .validate(
            &MountInfo {
                cv_path: "/data".into(),
                ufs_path: format!("file://{}", dir.display()),
                provider: Some(Provider::Opendal),
                replicas: Some(1),
                auto_cache: true,
                block_size: Some(1 << 20),
                ..Default::default()
            },
            &MasterConf::default(),
        )
        .unwrap()
        .unwrap();
        let plan = || ReadPlan {
            mount: mount.clone(),
            object: ReadObject::resolve(&mount, 1, "/data/a", 6, "\"fixture\"").unwrap(),
            generation: 1,
            peer_supported: true,
            probes: ProbeGate::new(1),
            acquire_timeout: Duration::from_millis(10),
        };
        let mut r = ReadThroughReader::new(fs.open_ufs(&path).await.unwrap(), plan(), async {
            panic!("nonzero read must bypass")
        });
        assert_eq!(r.fuse_read(2, 3).await.unwrap()[0].as_slice(), b"cde");
        let mut busy = ReadThroughReader::new(fs.open_ufs(&path).await.unwrap(), plan(), async {
            Err(ReadFailure::Busy)
        });
        assert_eq!(busy.read_as_string().await.unwrap(), "abcdef");
        let mut denied = ReadThroughReader::new(fs.open_ufs(&path).await.unwrap(), plan(), async {
            Err(ReadFailure::Denied)
        });
        assert!(denied.fuse_read(0, 2).await.is_err());
        assert!(denied.fuse_read(1, 2).await.is_err());
        std::fs::remove_file(dir.join("a")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
