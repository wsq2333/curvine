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

//! Control RPCs use a private listener. No retry by the ordinary RPC pool.
use super::read_through::ReadFailure;
use curvine_config::read_through::PocConfig;
use curvine_fs_api::RpcCode;
use curvine_proto::{ReadThroughOutcome, RtControl, RtOp, RtResponse, READ_THROUGH_PROTOCOL};
pub use curvine_rpc::read_through_auth::Pair;
use curvine_rpc::{
    handler::{Frame, RpcFrame},
    message::{MessageBuilder, RequestStatus},
    read_through_auth::Key,
};

pub fn request_id() -> u64 {
    rand::random::<u64>().max(1)
}

use std::{io, net::SocketAddr, time::Duration};
use tokio::net::TcpStream;

pub const IDLE: Duration = Duration::from_secs(3);
pub const LIFE: Duration = Duration::from_secs(30);

pub fn binding(worker: u32, term: u64, session: &str) -> Vec<u8> {
    format!("{}:{}:{}:{}", READ_THROUGH_PROTOCOL, worker, term, session).into_bytes()
}

#[derive(Clone)]
pub struct Peer {
    addr: SocketAddr,
    role: Pair,
    key: Key,
    worker: u32,
    multi: bool,
    term: Option<u64>,
}
impl Peer {
    pub fn new(cfg: &PocConfig, role: Pair) -> io::Result<Self> {
        cfg.check()
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        if cfg.topology.is_some() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let addr = if role == Pair::ClientWorker {
            cfg.worker_addr
        } else {
            cfg.master_addr
        };
        Ok(Self {
            addr,
            role,
            key: Key::load(&cfg.key_dir, role)?,
            worker: cfg.worker_id,
            multi: false,
            term: None,
        })
    }
    pub(super) fn is_data_peer(&self) -> bool {
        self.role == Pair::ClientWorker
    }
    pub fn worker(&self) -> u32 {
        self.worker
    }
    pub async fn open(&self, context: &[u8]) -> Result<RpcFrame, ReadFailure> {
        let io = TcpStream::connect(self.addr)
            .await
            .map_err(|_| ReadFailure::Unavailable)?;
        let io = self
            .key
            .connect(io, context)
            .await
            .map_err(|_| ReadFailure::Denied)?;
        Ok(RpcFrame::with_client(io, 64 << 10))
    }
    pub fn request(&self, op: RtOp, session: &str, ticket: &str) -> RtControl {
        RtControl {
            op: op as i32,
            protocol: if self.multi {
                curvine_proto::READ_THROUGH_CLUSTER_PROTOCOL
            } else {
                READ_THROUGH_PROTOCOL
            },
            leader_term: self.term,
            worker: self.worker,
            session: session.into(),
            ticket: ticket.into(),
            ..Default::default()
        }
    }
    pub async fn call(&self, req: RtControl) -> Result<RtResponse, ReadFailure> {
        tokio::time::timeout(IDLE, async {
            let mut f = self.open(&[]).await?;
            let msg = MessageBuilder::new_rpc(RpcCode::ReadThroughControl)
                .proto_header(req)
                .build();
            let id = msg.req_id();
            let seq = msg.seq_id();
            f.send(msg).await.map_err(|_| ReadFailure::Unavailable)?;
            let reply = f.receive().await.map_err(|_| ReadFailure::Unavailable)?;
            if reply.is_empty() && reply.time.is_none() {
                return Err(ReadFailure::Unavailable);
            }
            if reply.code() != i8::from(RpcCode::ReadThroughControl)
                || reply.req_id() != id
                || reply.seq_id() != seq
                || reply.request_status() != RequestStatus::Rpc
                || !reply.is_success()
                || reply.data_len() != 0
                || reply.header_len() > 65536
            {
                return Err(ReadFailure::Invalid);
            }
            let response = reply
                .parse_header::<RtResponse>()
                .map_err(|_| ReadFailure::Invalid)?;
            if response.outcome != ReadThroughOutcome::RtAccepted as i32 {
                return Err(super::read_through::refusal(ReadThroughOutcome::from_i32(
                    response.outcome,
                )));
            }
            Ok(response)
        })
        .await
        .map_err(|_| ReadFailure::Unavailable)?
    }
}

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Only discovery requests can move between endpoints. Returned peers stay
/// pinned to the responding endpoint and term for the lifetime of the ticket.
#[derive(Clone)]
pub struct MasterPeers {
    peers: Vec<Peer>,
    hint: Arc<AtomicUsize>,
}
impl MasterPeers {
    pub fn new(cfg: &PocConfig, role: Pair, worker: u32) -> io::Result<Self> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
        cfg.check().map_err(|_| invalid())?;
        if role == Pair::ClientWorker {
            return Err(invalid());
        }
        let peers = if let Some(t) = &cfg.topology {
            if role == Pair::WorkerMaster && !t.workers.iter().any(|w| w.id == worker) {
                return Err(invalid());
            }
            let key = Key::scoped(&cfg.key_dir, role, &t.cluster, worker)?;
            t.masters
                .iter()
                .map(|e| Peer {
                    addr: e.addr,
                    role,
                    key: key.clone(),
                    worker,
                    multi: true,
                    term: None,
                })
                .collect()
        } else {
            vec![Peer::new(cfg, role)?]
        };
        Ok(Self {
            peers,
            hint: Arc::default(),
        })
    }
    pub async fn discover(&self, session: &str) -> Result<(Peer, RtResponse), ReadFailure> {
        let first = self.hint.load(Ordering::Relaxed);
        let mut last = ReadFailure::Unavailable;
        for offset in 0..self.peers.len() {
            let index = (first + offset) % self.peers.len();
            let mut p = self.peers[index].clone();
            let op = if p.role == Pair::WorkerMaster {
                RtOp::RtRegister
            } else {
                RtOp::RtSnapshot
            };
            let call = p.call(p.request(op, session, ""));
            let result = if p.multi {
                tokio::time::timeout(IDLE / 3, call)
                    .await
                    .unwrap_or(Err(ReadFailure::Unavailable))
            } else {
                call.await
            };
            match result {
                Ok(r) => {
                    if p.multi {
                        p.term = Some(
                            r.scope
                                .as_ref()
                                .filter(|s| s.term != 0)
                                .ok_or(ReadFailure::Invalid)?
                                .term,
                        );
                    }
                    self.hint.store(index, Ordering::Relaxed);
                    return Ok((p, r));
                }
                Err(e @ (ReadFailure::Unavailable | ReadFailure::Busy)) => last = e,
                Err(e) => return Err(e),
            }
        }
        Err(last)
    }
}

impl Peer {
    pub fn data_peers(cfg: &PocConfig) -> io::Result<std::collections::HashMap<u32, Peer>> {
        let role = Pair::ClientWorker;
        cfg.check()
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        if let Some(t) = &cfg.topology {
            t.workers
                .iter()
                .map(|w| {
                    Ok((
                        w.id,
                        Peer {
                            addr: w.addr,
                            role,
                            worker: w.id,
                            key: Key::scoped(&cfg.key_dir, role, &t.cluster, w.id)?,
                            multi: true,
                            term: None,
                        },
                    ))
                })
                .collect()
        } else {
            Ok([(cfg.worker_id, Peer::new(cfg, role)?)].into())
        }
    }
}
