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
}
impl Peer {
    pub fn new(cfg: &PocConfig, role: Pair) -> io::Result<Self> {
        cfg.check()
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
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
            protocol: READ_THROUGH_PROTOCOL,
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
