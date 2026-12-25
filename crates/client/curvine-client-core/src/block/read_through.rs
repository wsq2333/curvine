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

use curvine_fs_api::RpcCode;
use curvine_io::DataSlice;
use curvine_proto::{
    ReadThroughCommand as Command, ReadThroughFrame as Reply, ReadThroughGrant,
    ReadThroughOutcome as Outcome, READ_THROUGH_MAX_FRAME, READ_THROUGH_PROTOCOL,
};
use curvine_rpc::handler::{Frame, RpcFrame};
use curvine_rpc::message::{Message, MessageBuilder, RequestStatus};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ReadFailure {
    Unavailable,
    Busy,
    Denied,
    Invalid,
}

/// Exclusive owner. Moving the frame out before awaiting prevents reuse
/// after cancellation or a partially consumed wire frame.
pub struct ReadChannel {
    frame: Option<RpcFrame>,
    ticket: Option<String>,
    version: String,
    length: i64,
    offset: i64,
    id: i64,
    seq: i32,
    chunk: u32,
    stall: Duration,
    deadline: Instant,
    done: bool,
}

impl ReadChannel {
    pub fn new(
        frame: RpcFrame,
        grant: ReadThroughGrant,
        version: String,
        length: i64,
        chunk: u32,
        stall: Duration,
        deadline: Instant,
    ) -> Result<Self, ReadFailure> {
        if grant.ticket.is_empty()
            || version.is_empty()
            || length <= 0
            || !(1..=READ_THROUGH_MAX_FRAME).contains(&chunk)
            || stall.is_zero()
        {
            return Err(ReadFailure::Invalid);
        }
        Ok(Self {
            frame: Some(frame),
            ticket: Some(grant.ticket),
            version,
            length,
            offset: 0,
            id: curvine_runtime::common::Utils::req_id(),
            seq: 0,
            chunk,
            stall,
            deadline,
            done: false,
        })
    }
    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn length(&self) -> i64 {
        self.length
    }
    pub fn offset(&self) -> i64 {
        self.offset
    }
    pub fn into_idle(self) -> Option<RpcFrame> {
        if self.done {
            self.frame
        } else {
            None
        }
    }

    pub async fn next_frame(&mut self) -> Result<DataSlice, ReadFailure> {
        if self.done {
            return Ok(DataSlice::Empty);
        }
        let size = (self.length - self.offset).min(self.chunk as i64) as u32;
        self.exchange(size).await
    }

    pub async fn close(&mut self) -> Result<(), ReadFailure> {
        if self.seq == 0 {
            self.frame.take();
            self.done = true;
        }
        if !self.done {
            self.exchange(0).await?;
        }
        Ok(())
    }

    async fn exchange(&mut self, size: u32) -> Result<DataSlice, ReadFailure> {
        let mut frame = self.frame.take().ok_or(ReadFailure::Unavailable)?;
        let status = if size == 0 {
            RequestStatus::Complete
        } else if self.seq == 0 {
            RequestStatus::Open
        } else {
            RequestStatus::Running
        };
        let request = MessageBuilder::new_rpc(RpcCode::ReadThrough)
            .req_id(self.id)
            .seq_id(self.seq)
            .request(status)
            .proto_header(Command {
                protocol: READ_THROUGH_PROTOCOL,
                offset: self.offset,
                size,
                ticket: self.ticket.take(),
            })
            .build();
        let deadline = self.deadline.min(Instant::now() + self.stall);
        if deadline <= Instant::now() {
            return Err(ReadFailure::Unavailable);
        }
        let response = timeout_at(deadline, async {
            frame.send(request).await?;
            frame.receive().await
        })
        .await
        .map_err(|_| ReadFailure::Unavailable)?
        .map_err(|_| ReadFailure::Unavailable)?;
        let eof = size == 0 || self.offset + size as i64 == self.length;
        let data = check(
            response,
            self.id,
            self.seq,
            status,
            self.offset,
            size,
            eof,
            &self.version,
        )?;
        self.offset += size as i64;
        self.seq = self.seq.checked_add(1).ok_or(ReadFailure::Invalid)?;
        self.done = eof;
        self.frame = Some(frame);
        Ok(data)
    }
}

#[allow(clippy::too_many_arguments)]
fn check(
    msg: Message,
    id: i64,
    seq: i32,
    status: RequestStatus,
    offset: i64,
    size: u32,
    eof: bool,
    version: &str,
) -> Result<DataSlice, ReadFailure> {
    // RpcFrame signals an orderly peer shutdown with Message::empty().
    if msg.is_empty() {
        return Err(ReadFailure::Unavailable);
    }
    if msg.code() != i8::from(RpcCode::ReadThrough)
        || msg.req_id() != id
        || msg.seq_id() != seq
        || msg.request_status() != status
        || !msg.is_success()
        || msg.header_len() > 4096
    {
        return Err(ReadFailure::Invalid);
    }
    let h = msg
        .parse_header::<Reply>()
        .map_err(|_| ReadFailure::Invalid)?;
    match Outcome::from_i32(h.outcome) {
        Some(Outcome::RtAccepted) => (),
        Some(Outcome::RtBusy) => return Err(ReadFailure::Busy),
        Some(Outcome::RtBypass) => return Err(ReadFailure::Unavailable),
        _ => return Err(ReadFailure::Denied),
    }
    if h.offset != offset
        || h.eof != eof
        || msg.data_len() != size as usize
        || h.version.as_deref() != (seq == 0).then_some(version)
    {
        return Err(ReadFailure::Invalid);
    }
    Ok(msg.data)
}

#[test]
fn read_through_rejects_mismatched_replies() {
    let req = MessageBuilder::new_rpc(RpcCode::ReadThrough)
        .request(RequestStatus::Open)
        .req_id(3)
        .seq_id(0)
        .build();
    let run = |version: &str, off: i64, code: i32| {
        let m = MessageBuilder::success_with_header(
            &req,
            Reply {
                offset: off,
                eof: true,
                version: Some(version.into()),
                outcome: code,
            },
        )
        .data(DataSlice::Bytes(bytes::Bytes::from_static(b"x")))
        .build();
        check(m, 3, 0, RequestStatus::Open, 0, 1, true, "v1")
    };
    assert!(run("v1", 0, Outcome::RtAccepted as i32).is_ok());
    assert!(run("v2", 0, Outcome::RtAccepted as i32).is_err());
    assert!(run("v1", 3, Outcome::RtAccepted as i32).is_err());
    assert!(matches!(run("v1", 0, 999), Err(ReadFailure::Denied)));
}

/// Send one request on an exclusive, authenticated Leader connection. The
/// outer Reader bounds acquisition time, including any connection setup.
/// Cancellation discards the frame, even halfway through a response.
pub async fn acquire(
    slot: &mut Option<RpcFrame>,
    req: curvine_proto::AcquireReadThroughRequest,
) -> Result<ReadThroughGrant, ReadFailure> {
    let mut frame = slot.take().ok_or(ReadFailure::Unavailable)?;
    let term = req.miss.term;
    let msg = MessageBuilder::new_rpc(RpcCode::AcquireReadThrough)
        .proto_header(req)
        .build();
    let id = msg.req_id();
    let seq = msg.seq_id();
    frame
        .send(msg)
        .await
        .map_err(|_| ReadFailure::Unavailable)?;
    let response = frame
        .receive()
        .await
        .map_err(|_| ReadFailure::Unavailable)?;
    if response.is_empty() {
        return Err(ReadFailure::Unavailable);
    }
    if response.code() != i8::from(RpcCode::AcquireReadThrough)
        || response.req_id() != id
        || response.seq_id() != seq
        || response.request_status() != RequestStatus::Rpc
        || !response.is_success()
        || response.data_len() != 0
        || response.header_len() > 4096
    {
        return Err(ReadFailure::Invalid);
    }
    let reply = response
        .parse_header::<curvine_proto::AcquireReadThroughResponse>()
        .map_err(|_| ReadFailure::Invalid)?;
    let grant = check_grant(reply, term)?;
    *slot = Some(frame);
    Ok(grant)
}

fn check_grant(
    reply: curvine_proto::AcquireReadThroughResponse,
    term: u64,
) -> Result<ReadThroughGrant, ReadFailure> {
    match (Outcome::from_i32(reply.outcome), reply.grant) {
        (Some(Outcome::RtAccepted), Some(g))
            if g.term == term && !g.session.is_empty() && !g.ticket.is_empty() =>
        {
            Ok(g)
        }
        (Some(Outcome::RtBusy), None) => Err(ReadFailure::Busy),
        (Some(Outcome::RtBypass | Outcome::RtHit | Outcome::RtStale), None) => {
            Err(ReadFailure::Unavailable)
        }
        (Some(Outcome::RtDenied), None) => Err(ReadFailure::Denied),
        _ => Err(ReadFailure::Invalid),
    }
}

#[test]
fn read_through_validates_grant_term_and_outcome() {
    let mut reply = curvine_proto::AcquireReadThroughResponse {
        grant: Some(ReadThroughGrant {
            term: 1,
            ticket: "once".into(),
            session: "worker".into(),
            worker: 1,
        }),
        outcome: Outcome::RtAccepted as i32,
    };
    assert!(check_grant(reply.clone(), 1).is_ok());
    assert_eq!(check_grant(reply.clone(), 2), Err(ReadFailure::Invalid));
    reply.outcome = Outcome::RtBusy as i32;
    assert_eq!(check_grant(reply.clone(), 1), Err(ReadFailure::Invalid));
    reply.grant = None;
    assert_eq!(check_grant(reply.clone(), 1), Err(ReadFailure::Busy));
    reply.outcome = 999;
    assert_eq!(check_grant(reply, 1), Err(ReadFailure::Invalid));
}
