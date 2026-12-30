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

//! Dedicated data endpoint. The ordinary block handler cannot open a source.
use super::{
    cache_writer::FillBudget,
    coordinator,
    stream::{serve_one, Authorized},
    EndpointBudget, ReadBudget,
};
use crate::block::BlockStore;
use curvine_client_core::block::{
    read_through::ReadFailure,
    read_through_control::{binding, MasterPeers, Peer, IDLE, LIFE},
};
use curvine_client_core::block::{read_through_metrics as rt, read_through_tuning::Tuning};
use curvine_config::read_through::{EligibleMount, PocConfig, ReadObject};
use curvine_proto::{ReadThroughOutcome as Why, RtOp};
use curvine_rpc::{
    handler::RpcFrame,
    read_through_auth::{Key, Pair},
};
use curvine_unified_fs::read_through_source::ReadThroughSource;
use std::{io, sync::Arc};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::{sleep, timeout, Duration, Instant},
};

fn refuse(e: ReadFailure) -> Why {
    match e {
        ReadFailure::Busy | ReadFailure::Unavailable => Why::RtBusy,
        ReadFailure::Hit => Why::RtHit,
        ReadFailure::Stale => Why::RtStale,
        ReadFailure::SourceChanged => Why::RtSourceChanged,
        ReadFailure::SourceError => Why::RtSourceError,
        ReadFailure::Denied => Why::RtDenied,
        ReadFailure::Invalid => Why::RtInvalid,
    }
}

// One immutable view per accepted socket. A refresh never changes the
// binding of a connection already in its handshake or serving a read.
#[derive(Clone)]
struct Registration {
    peer: Peer,
    source: ReadThroughSource,
    generation: u64,
    term: u64,
}

struct Service {
    mount: EligibleMount,
    store: BlockStore,
    session: String,
    peers: MasterPeers,
    key: Key,
    reads: EndpointBudget,
    fills: Arc<FillBudget>,
}

impl Service {
    async fn register(&self, previous: Option<&Registration>) -> io::Result<Option<Registration>> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let (peer, scope) = match self.peers.discover(&self.session).await {
            Ok((peer, reply)) => (peer, reply.scope.ok_or_else(invalid)?),
            Err(ReadFailure::Busy | ReadFailure::Unavailable | ReadFailure::Stale) => {
                return Ok(None)
            }
            Err(_) => return Err(invalid()),
        };
        if scope.term == 0
            || scope.mount_id != self.mount.info().mount_id
            || scope.fingerprint != self.mount.fingerprint()
            || scope.block_size != self.mount.block_size()
        {
            return Err(invalid());
        }
        let source = match previous {
            Some(old) if old.generation == scope.generation => old.source.clone(),
            _ => ReadThroughSource::new(self.mount.clone(), scope.generation)
                .map_err(|_| invalid())?,
        };
        Ok(Some(Registration {
            peer,
            term: scope.term,
            generation: scope.generation,
            source,
        }))
    }

    async fn handle(&self, sock: TcpStream, view: Registration) -> Option<()> {
        let peer = &view.peer;
        let ctx = binding(peer.worker(), view.term, &self.session);
        let (sock, _) = timeout(
            IDLE,
            Key::accept(sock, std::slice::from_ref(&self.key), &ctx),
        )
        .await
        .ok()?
        .ok()?;
        let mut frame = RpcFrame::with_client(sock, 64 << 10);
        let mut job = None;
        let mut finish = None;
        let deadline = Instant::now() + LIFE;
        let _ = serve_one(&mut frame, &self.reads, IDLE, LIFE, |ticket| {
            let job = &mut job;
            let finish = &mut finish;
            async move {
                let msg = peer.request(RtOp::RtClaim, &self.session, &ticket);
                let req = peer
                    .call(msg)
                    .await
                    .map_err(refuse)?
                    .request
                    .ok_or(Why::RtInvalid)?;
                *finish = Some(peer.request(RtOp::RtFinish, &self.session, &ticket));
                if req.miss.term != view.term
                    || req.miss.mount_id != self.mount.info().mount_id
                    || req.miss.fingerprint != self.mount.fingerprint()
                    || req.miss.block_size != self.mount.block_size()
                {
                    return Err(Why::RtStale);
                }
                let object = ReadObject::resolve(
                    &self.mount,
                    req.miss.generation,
                    &req.path,
                    req.length,
                    &req.version,
                )
                .ok_or(Why::RtDenied)?;
                // A namespace invalidation changes the generation. Only rebind when the
                // trusted snapshot still matches; never open a URI supplied by the reader.
                let source = if view.generation == req.miss.generation {
                    view.source
                } else {
                    ReadThroughSource::new(self.mount.clone(), req.miss.generation)
                        .map_err(|_| Why::RtDenied)?
                };
                let mut auth = Authorized::open(&source, object, ()).await?;
                if let Some((opened, mtime, fill)) = auth.try_fill(&self.fills) {
                    let mut prepare = peer.request(RtOp::RtPrepare, &self.session, &ticket);
                    if opened.etag() != req.version || opened.length() != req.length {
                        return Err(Why::RtSourceChanged);
                    }
                    prepare.verified = Some(req);
                    *job = Some(tokio::spawn(coordinator::write(
                        peer.clone(),
                        self.store.clone(),
                        prepare,
                        mtime,
                        fill,
                        deadline,
                    )));
                }
                Ok(auth)
            }
        })
        .await;
        // Close the foreground transport before joining disk or control work.
        drop(frame);
        if let Some(writer) = job {
            if writer.await.is_err() {
                return None;
            }
        }
        if let Some(msg) = finish {
            let _ = peer.call(msg).await;
        }
        Some(())
    }
}

pub async fn listen(
    cfg: &PocConfig,
    mount: EligibleMount,
    store: BlockStore,
    session: String,
    mut stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
    let id = store.worker_id().map_err(|_| invalid())?;
    if session.is_empty()
        || (cfg.topology.is_none() && id != cfg.worker_id)
        || mount.info().mount_id != cfg.mount_id
        || mount.info().cv_path != cfg.root
    {
        return Err(invalid());
    }
    let peers = MasterPeers::new(cfg, Pair::WorkerMaster, id)?;
    let (addr, key) = if let Some(t) = &cfg.topology {
        let w = t.workers.iter().find(|w| w.id == id).ok_or_else(invalid)?;
        (
            w.addr,
            Key::scoped(&cfg.key_dir, Pair::ClientWorker, &t.cluster, id)?,
        )
    } else {
        (
            cfg.worker_addr,
            Key::load(&cfg.key_dir, Pair::ClientWorker)?,
        )
    };
    let listener = TcpListener::bind(addr).await?;
    let tuning = Tuning::watch(cfg);
    let bytes = 256 << 20;
    let budget = Arc::new(ReadBudget::new(128, bytes).ok_or_else(invalid)?);
    let mut reads = EndpointBudget::new(budget, 128, bytes).ok_or_else(invalid)?;
    reads.tuning = Some(tuning.clone());
    let svc = Arc::new(Service {
        mount,
        store,
        session,
        peers,
        key,
        reads,
        fills: Arc::new(FillBudget::tuned(tuning.clone())),
    });
    let mut view = svc.register(None).await?;
    if cfg.topology.is_some() {
        rt::node("worker", u64::from(id));
    }
    if view.is_none() {
        log::warn!("read-through waiting for master registration");
    }
    tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        let mut retry = 1;
        let mut sample = tokio::time::interval(Duration::from_secs(1));
        // Reuse this listener and both budgets across registrations.
        // Keep one refresh future across accepts so traffic cannot starve it.
        'serve: loop {
            let delay = if view.is_some() { 5 } else { retry };
            let previous = view.clone();
            let refresh = async {
                sleep(Duration::from_secs(delay)).await;
                svc.register(previous.as_ref()).await
            };
            tokio::pin!(refresh);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop => break 'serve,
                    next = &mut refresh => {
                        match next {
                            Ok(Some(new)) => {
                                view = Some(new);
                                retry = 1;
                            }
                            Ok(None) => {
                                if view.take().is_none() {
                                    retry = (retry * 2).min(5);
                                }
                            }
                            Err(_) => {
                                log::warn!("read-through registration rejected, stopping private endpoint");
                                break 'serve;
                            }
                        }
                        break;
                    }
                    _ = sample.tick() => {
                        svc.fills.report();
                        let load=svc.reads.worker.load();
                        rt::gauge("worker_reads_used",load.sessions);
                        rt::gauge("worker_read_bytes",load.bytes);
                    }
                    _ = tasks.join_next(), if !tasks.is_empty() => {},
                    result = listener.accept(), if view.is_some() && tasks.len() < tuning.get().worker_connections => {
                        let Ok((sock, _)) = result else { break 'serve };
                        let Some(snapshot) = view.clone() else { continue };
                        let s = svc.clone();
                        tasks.spawn(async move { s.handle(sock, snapshot).await; });
                    }
                }
            }
        }
        drop(listener);
        while tasks.join_next().await.is_some() {}
    });
    Ok(())
}
