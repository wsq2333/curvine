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

//! One Open and a sequence of pull requests on an exclusive connection.
//! The caller must discard the connection after any error/cancellation.
use super::EndpointBudget;
use curvine_config::read_through::{EligibleMount, PinnedReader, ReadObject};
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{Reader, RpcCode};
use curvine_io::DataSlice;
use curvine_proto::{
    ReadThroughCommand as Command, ReadThroughFrame as Reply, ReadThroughOutcome as Outcome,
    READ_THROUGH_MAX_FRAME, READ_THROUGH_PROTOCOL,
};
use curvine_rpc::handler::{Frame, RpcFrame};
use curvine_rpc::message::{Message, MessageBuilder, RequestStatus};
use std::{future::Future, time::Duration};
use tokio::time::{timeout, timeout_at, Instant};

/// Constructed only by the trusted claim callback after resolving the
/// server-side URI and verifying the opened object against the grant.
pub struct Authorized<R, G> {
    reader: R,
    object: ReadObject,
    _lease: G,
}

impl<R: PinnedReader, G> Authorized<R, G> {
    pub fn bind(
        mount: &EligibleMount,
        generation: u64,
        object: ReadObject,
        reader: R,
        lease: G,
    ) -> Result<Self, Outcome> {
        if !object.matches(mount, generation, &reader) {
            return Err(Outcome::RtDenied);
        }
        Ok(Self {
            reader,
            object,
            _lease: lease,
        })
    }
}

fn invalid() -> FsError {
    FsError::invalid_argument("invalid read-through stream")
}

fn parse(msg: &Message, seq: i32, off: i64) -> FsResult<Command> {
    if msg.code() != i8::from(RpcCode::ReadThrough)
        || msg.seq_id() != seq
        || msg.data_len() != 0
        || msg.header_len() > 4096
    {
        return Err(invalid());
    }
    let c = msg.parse_header::<Command>()?;
    if c.protocol != READ_THROUGH_PROTOCOL || c.offset != off {
        return Err(invalid());
    }
    Ok(c)
}

fn reply(
    req: &Message,
    outcome: Outcome,
    offset: i64,
    version: Option<String>,
    eof: bool,
    data: DataSlice,
) -> Message {
    MessageBuilder::success_with_header(
        req,
        Reply {
            outcome: outcome as i32,
            offset,
            eof,
            version,
        },
    )
    .data(data)
    .build()
}

async fn read_frame<R: Reader>(reader: &mut R, size: usize) -> FsResult<DataSlice> {
    let first = reader.async_read(Some(size)).await?;
    if first.len() == size {
        return Ok(first);
    }
    if first.is_empty() || first.len() > size {
        return Err(invalid());
    }
    let mut data = bytes::BytesMut::with_capacity(size);
    data.extend_from_slice(first.as_slice());
    while data.len() < size {
        let part = reader.async_read(Some(size - data.len())).await?;
        if part.is_empty() || part.len() > size - data.len() {
            return Err(invalid());
        }
        data.extend_from_slice(part.as_slice());
    }
    Ok(DataSlice::Buffer(data))
}

/// Run in an asynchronous task on an already authenticated connection.
/// No synchronous handler lock spans I/O. Idle and total timeouts bound
/// permit lifetimes even when a peer disappears halfway through a request.
pub async fn serve_one<R: Reader, G, F: Future<Output = Result<Authorized<R, G>, Outcome>>>(
    io: &mut RpcFrame,
    budget: &EndpointBudget,
    idle: Duration,
    lifetime: Duration,
    claim: impl FnOnce(String) -> F,
) -> FsResult<()> {
    let mut req = timeout(idle, io.receive()).await??;
    let mut cmd = parse(&req, 0, 0)?;
    if req.request_status() != RequestStatus::Open
        || !(1..=READ_THROUGH_MAX_FRAME).contains(&cmd.size)
    {
        return Err(invalid());
    }
    let ticket = cmd
        .ticket
        .take()
        .filter(|v| !v.is_empty())
        .ok_or_else(invalid)?;
    let deadline = Instant::now() + lifetime;
    let id = req.req_id();
    let cap = cmd.size;
    let Some(_permits) = budget.try_enter(cap) else {
        timeout(
            idle,
            io.send(reply(
                &req,
                Outcome::RtBusy,
                0,
                None,
                false,
                DataSlice::Empty,
            )),
        )
        .await??;
        return Ok(());
    };
    let mut obj = match timeout_at(deadline.min(Instant::now() + idle), claim(ticket)).await? {
        Ok(v) => v,
        other => {
            let reason = match other {
                Err(Outcome::RtBusy) => Outcome::RtBusy,
                Err(Outcome::RtBypass) => Outcome::RtBypass,
                _ => Outcome::RtDenied,
            };
            timeout(
                idle,
                io.send(reply(&req, reason, 0, None, false, DataSlice::Empty)),
            )
            .await??;
            return Ok(());
        }
    };
    let mut pos = 0;
    let mut seq = 0i32;
    loop {
        if req.req_id() != id || cmd.size > cap {
            return Err(invalid());
        }
        if req.request_status() == RequestStatus::Complete && seq > 0 && cmd.size == 0 {
            timeout_at(deadline, obj.reader.complete()).await??;
            timeout_at(
                deadline,
                io.send(reply(
                    &req,
                    Outcome::RtAccepted,
                    pos,
                    None,
                    true,
                    DataSlice::Empty,
                )),
            )
            .await??;
            return Ok(());
        }
        if (seq > 0 && req.request_status() != RequestStatus::Running)
            || !cmd.valid_range(obj.object.length())
        {
            return Err(invalid());
        }
        let data = timeout_at(
            deadline.min(Instant::now() + idle),
            read_frame(&mut obj.reader, cmd.size as usize),
        )
        .await??;
        let next = pos + cmd.size as i64;
        let eof = next == obj.object.length();
        if eof {
            timeout_at(deadline, obj.reader.complete()).await??;
        }
        let frame = reply(
            &req,
            Outcome::RtAccepted,
            pos,
            (seq == 0).then(|| obj.object.etag().to_owned()),
            eof,
            data,
        );
        timeout_at(deadline.min(Instant::now() + idle), io.send(frame)).await??;
        if eof {
            return Ok(());
        }
        pos = next;
        seq = seq.checked_add(1).ok_or_else(invalid)?;
        req = timeout_at(deadline.min(Instant::now() + idle), io.receive()).await??;
        cmd = parse(&req, seq, pos)?;
        if cmd.ticket.is_some() {
            return Err(invalid());
        }
    }
}

#[test]
fn read_through_frame_rejects_wrong_sequence_and_offset() {
    let req = MessageBuilder::new_rpc(RpcCode::ReadThrough)
        .seq_id(1)
        .proto_header(Command {
            protocol: 1,
            offset: 4,
            size: 8,
            ticket: None,
        })
        .build();
    assert!(parse(&req, 1, 4).is_ok());
    assert!(parse(&req, 2, 4).is_err());
    assert!(parse(&req, 1, 5).is_err());
}
