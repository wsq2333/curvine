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

//! Lazy worker acquisition with same-version direct continuation.
//! Requires a pinned, immutable, non-reused object and independent direct access.
use crate::{
    read_probe::{Probe, ProbeGate, ProbeKey},
    read_through_source::{source_failure, BoundReader},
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

pub struct ReadPlan {
    pub mount: EligibleMount,
    pub object: ReadObject,
    pub generation: u64,
    pub peer_supported: bool,
    /// Stable, scoped identifier from the trusted local caller, never a ticket.
    pub principal_id: Option<String>,
    pub probes: Arc<ProbeGate>,
    pub acquire_timeout: Duration,
}

impl ReadPlan {
    pub fn probe_key(&self) -> Option<ProbeKey> {
        ProbeKey::new(&self.object, self.principal_id.as_deref()?)
    }
}

pub struct ReadThroughReader<F> {
    direct: BoundReader,
    plan: ReadPlan,
    acquire: Option<(ProbeKey, F)>,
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
    pub fn new(direct: BoundReader, plan: ReadPlan, acquire: F) -> Self {
        let key = if direct.origin().1 != plan.generation
            || plan.object.generation() != plan.generation
        {
            Err(ReadFailure::Stale)
        } else if !plan.object.matches(&plan.mount, plan.generation, &direct) {
            Err(ReadFailure::Invalid)
        } else {
            plan.probe_key().ok_or(ReadFailure::Denied)
        };
        let (acquire, failure) = match key {
            Ok(key) => (Some((key, acquire)), None),
            Err(reason) => (None, Some(reason)),
        };
        Self {
            direct,
            plan,
            acquire,
            probe: None,
            channel: None,
            pos: 0,
            chunk: DataSlice::Empty,
            failure,
            direct_only: false,
            served: 0,
        }
    }

    /// Hit requests a cache lookup. Stale requires a new plan. Neither is a bypass.
    pub fn failure(&self) -> Option<ReadFailure> {
        self.failure
    }

    #[cfg(feature = "read-through-poc")]
    pub(super) fn set_source(&mut self, source: curvine_fs_api::UfsReadSource) {
        self.direct.set_source(source);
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

    fn fail(&mut self, reason: ReadFailure, probe: Option<Probe>) -> FsResult<()> {
        count_fallback(reason);
        if reason == ReadFailure::Busy {
            if let Some(probe) = probe {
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
        // Only an idle reader between frames may retain a probe. Dropping
        // this future must release it even if the reader stays alive.
        let mut probe = self.probe.take();
        if let Some((key, acquire)) = self.acquire.take() {
            let p = &self.plan;
            if p.mount.route(self.len(), self.pos, p.peer_supported) != Route::Proxy {
                self.bypass();
            } else if let Some(permit) = p.probes.try_start(key, Instant::now()) {
                probe = Some(permit);
                // An interrupted authorization must never turn into a silent
                // bypass on the next read.
                self.failure = Some(ReadFailure::Invalid);
                let result = tokio::time::timeout(p.acquire_timeout, acquire).await;
                self.failure = None;
                match result {
                    Ok(Ok(ch)) if ch.object() == &p.object && ch.offset() == 0 => {
                        self.channel = Some(ch)
                    }
                    Ok(Ok(_)) => self.fail(ReadFailure::Invalid, probe.take())?,
                    Ok(Err(e)) => self.fail(e, probe.take())?,
                    Err(_) => self.fail(ReadFailure::Unavailable, probe.take())?,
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
                    if ch.offset() < ch.object().length() {
                        self.probe = probe;
                    }
                    self.served += chunk.len() as i64;
                    return Ok(chunk);
                }
                Err(e) => self.fail(e, probe.take())?,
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
            self.failure = Some(source_failure(err));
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
        // Reader::read_chunk can serve a buffered tail without read_chunk0.
        // Invalidate both paths before the first cancellable operation.
        self.failure.get_or_insert(ReadFailure::Invalid);
        self.chunk = DataSlice::Empty;
        self.acquire = None;
        let mut probe = self.probe.take();
        let close = if let Some(ch) = &mut self.channel {
            match ch.close().await {
                Err(reason) => self.fail(reason, probe.take()),
                Ok(()) => Ok(()),
            }
        } else {
            Ok(())
        };
        drop(probe);
        let direct = self.direct.complete().await;
        close.and(direct)
    }
}

use std::sync::atomic::{AtomicU64, Ordering as CountOrder};
static BUSY: AtomicU64 = AtomicU64::new(0);
static UNAVAILABLE: AtomicU64 = AtomicU64::new(0);
pub(super) fn count_fallback(reason: ReadFailure) {
    let counter = match reason {
        ReadFailure::Busy => &BUSY,
        ReadFailure::Unavailable => &UNAVAILABLE,
        _ => return,
    };
    counter.fetch_add(1, CountOrder::Relaxed);
}
/// Process-local SDK fallbacks by reason (busy, unavailable). No path labels.
pub fn read_through_fallbacks() -> (u64, u64) {
    (
        BUSY.load(CountOrder::Relaxed),
        UNAVAILABLE.load(CountOrder::Relaxed),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_through_source::ReadThroughSource;
    use curvine_config::read_through::PinnedSource;
    use curvine_config::{read_through::ReadPolicy, MasterConf};
    use curvine_model::{MountInfo, Provider};
    #[tokio::test]
    async fn read_through_lazy_seek_busy_and_denied() {
        let dir = std::env::temp_dir().join(curvine_runtime::common::Utils::uuid());
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(dir.join("a"), b"abcdef").unwrap();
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
        let fs = ReadThroughSource::new(mount.clone(), 1).unwrap();
        let plan = || ReadPlan {
            mount: mount.clone(),
            object: ReadObject::resolve(&mount, 1, "/data/a", 6, "\"fixture\"").unwrap(),
            generation: 1,
            peer_supported: true,
            principal_id: Some("test".into()),
            probes: ProbeGate::new(1),
            acquire_timeout: Duration::from_millis(10),
        };
        for principal_id in [None, Some(String::new()), Some("  ".into())] {
            let mut p = plan();
            p.principal_id = principal_id;
            let mut rejected =
                ReadThroughReader::new(fs.open("/data/a").await.unwrap(), p, async {
                    panic!("missing principal must not acquire")
                });
            assert!(rejected.fuse_read(0, 1).await.is_err());
            assert!(rejected.fuse_read(1, 1).await.is_err());
            assert_eq!(rejected.failure(), Some(ReadFailure::Denied));
        }
        let mut r = ReadThroughReader::new(fs.open("/data/a").await.unwrap(), plan(), async {
            panic!("nonzero read must bypass")
        });
        assert_eq!(r.fuse_read(2, 3).await.unwrap()[0].as_slice(), b"cde");
        let mut busy = ReadThroughReader::new(fs.open("/data/a").await.unwrap(), plan(), async {
            Err(ReadFailure::Busy)
        });
        assert_eq!(busy.read_as_string().await.unwrap(), "abcdef");
        let mut denied = ReadThroughReader::new(fs.open("/data/a").await.unwrap(), plan(), async {
            Err(ReadFailure::Denied)
        });
        assert!(denied.fuse_read(0, 2).await.is_err());
        assert!(denied.fuse_read(1, 2).await.is_err());
        std::fs::remove_file(dir.join("a")).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }
}
