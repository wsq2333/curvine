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

//! A selected mount has one owner for the lifetime of an open, including bypasses.
use super::{
    read_probe::ProbeGate,
    read_through_reader::{ReadPlan, ReadThroughReader},
    read_through_source::ReadThroughSource,
    UfsReader, UnifiedReader,
};
use curvine_client_core::{
    block::{
        read_through::{acquire, ReadChannel, ReadFailure, WorkerConnection},
        read_through_control::{request_id, MasterPeers, Pair, Peer, IDLE, LIFE},
    },
    file::CurvineFileSystem,
};
use curvine_config::{
    read_through::{EligibleMount, PinnedSource, PocConfig, Route},
    ClusterConf, MasterConf,
};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Path, Reader, UfsReadSource};
use curvine_model::MountInfo;
use curvine_proto::{AcquireReadThroughRequest, READ_THROUGH_MAX_FRAME};
use curvine_runtime::sync::FastMutex;
use std::{future::Future, pin::Pin, sync::Arc};

type Connect = Pin<Box<dyn Future<Output = Result<ReadChannel, ReadFailure>> + Send + Sync>>;
pub type PocReader = ReadThroughReader<Connect>;

pub(super) struct PocClient {
    cfg: PocConfig,
    master: MasterPeers,
    workers: Arc<std::collections::HashMap<u32, Peer>>,
    probes: Arc<ProbeGate>,
    source: FastMutex<Option<ReadThroughSource>>,
}

fn invalid() -> FsError {
    FsError::invalid_argument("read-through scope or authorization invalid")
}

impl PocClient {
    pub(super) fn configured(conf: &ClusterConf) -> FsResult<Option<Arc<Self>>> {
        let Some(cfg) = &conf.read_through_poc else {
            return Ok(None);
        };
        if cfg
            .topology
            .as_ref()
            .is_some_and(|t| !t.check_members(conf))
            || !conf.client.enable_unified_fs
            || !conf.client.enable_rust_read_ufs
        {
            return Err(invalid());
        }
        Ok(Some(Arc::new(Self {
            cfg: cfg.clone(),
            master: MasterPeers::new(cfg, Pair::ClientMaster, 0).map_err(|_| invalid())?,
            workers: Arc::new(Peer::data_peers(cfg).map_err(|_| invalid())?),
            probes: ProbeGate::new(64),
            source: FastMutex::new(None),
        })))
    }

    pub(super) fn select(
        &self,
        m: &MountInfo,
        target: &str,
        limits: &MasterConf,
    ) -> FsResult<Option<(&Self, EligibleMount)>> {
        let inside = target
            .strip_prefix(&self.cfg.root)
            .is_some_and(|s| s.is_empty() || s.starts_with('/'));
        if !inside
            && m.mount_id != self.cfg.mount_id
            && m.cv_path != self.cfg.root
            && m.bind_of != Some(self.cfg.mount_id)
        {
            return Ok(None);
        }
        let mount = self.cfg.resolve(m, limits).map_err(|_| invalid())?;
        mount.source_path(target).ok_or_else(invalid)?;
        Ok(Some((self, mount)))
    }

    fn source(&self, m: &EligibleMount, generation: u64) -> FsResult<ReadThroughSource> {
        let mut cache = self.source.lock();
        if let Some(src) = cache.as_ref() {
            let (old, epoch) = src.origin();
            if epoch == generation && old.fingerprint() == m.fingerprint() {
                return Ok(src.clone());
            }
        }
        let src = ReadThroughSource::new(m.clone(), generation)?;
        *cache = Some(src.clone());
        Ok(src)
    }

    pub(super) async fn open(
        &self,
        cv: &CurvineFileSystem,
        mount: EligibleMount,
        path: &Path,
        error: Option<FsError>,
    ) -> FsResult<UnifiedReader> {
        let scope = match error {
            Some(FsError::FileNotFound(_)) => match self.master.discover("").await {
                Ok((leader, reply)) => {
                    let s = reply.scope.ok_or_else(invalid)?;
                    if s.mount_id != mount.info().mount_id
                        || s.block_size != mount.block_size()
                        || s.fingerprint != mount.fingerprint()
                        || s.term == 0
                    {
                        return Err(invalid());
                    }
                    Some((s, leader))
                }
                Err(e @ (ReadFailure::Busy | ReadFailure::Unavailable)) => {
                    super::read_through_reader::count_fallback(e);
                    None
                }
                Err(_) => return Err(invalid()),
            },
            None | Some(FsError::Expired(_) | FsError::Timeout(_)) => None,
            Some(e) => return Err(e),
        };
        let generation = scope.as_ref().map_or(0, |(s, _)| s.generation);
        let direct = self
            .source(&mount, generation)?
            .open_for(&mount, generation, path.path())
            .await
            .map_err(|_| FsError::common("read-through source unavailable or changed"))?;
        let reader = if let Some((miss, master)) =
            scope.filter(|_| mount.route(direct.len(), 0, true) == Route::Proxy)
        {
            let object = direct.object(path.path())?;
            let plan = ReadPlan {
                mount,
                object: object.clone(),
                generation,
                peer_supported: true,
                principal_id: Some("dedicated-reader".into()),
                probes: self.probes.clone(),
                acquire_timeout: IDLE,
            };
            let workers = self.workers.clone();
            let cv = cv.clone();
            let path = path.clone();
            let connect: Connect = Box::pin(async move {
                let deadline = tokio::time::Instant::now() + LIFE;
                let req = AcquireReadThroughRequest {
                    miss,
                    path: object.target().into(),
                    length: object.length(),
                    version: object.etag().into(),
                    request_id: request_id(),
                };
                let mut slot = Some(master.open(&[]).await?);
                let grant = match acquire(&mut slot, req, object).await {
                    Err(ReadFailure::Hit) => {
                        // Ordinary locations do not attest a strong ETag. Never switch
                        // versions or re-enter open and enqueue a second fill.
                        return match cv.get_block_locations(&path).await {
                            Ok(_) | Err(FsError::FileNotFound(_) | FsError::Expired(_)) => {
                                Err(ReadFailure::Unavailable)
                            }
                            Err(_) => Err(ReadFailure::Denied),
                        };
                    }
                    other => other?,
                };
                let worker = workers.get(&grant.worker()).ok_or(ReadFailure::Denied)?;
                let conn = WorkerConnection::connect(worker, &grant).await?;
                ReadChannel::new(conn, grant, READ_THROUGH_MAX_FRAME, IDLE, deadline)
            });
            UnifiedReader::ReadThrough(Box::new(ReadThroughReader::new(direct, plan, connect)))
        } else {
            let UfsReader::Opendal(reader) = direct.into_reader() else {
                return Err(invalid());
            };
            UnifiedReader::Opendal(reader)
        };
        Ok(reader.with_ufs_source(UfsReadSource::Foreground))
    }
}
