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
#[cfg(feature = "read-through-poc")]
use super::cache_writer::{Fill, FillBudget, Producer};
use super::EndpointBudget;
use curvine_config::read_through::{EligibleMount, PinnedReader, PinnedSource, ReadObject};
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
    #[cfg(feature = "read-through-poc")]
    fill: Option<Producer>,
}

impl<R: PinnedReader, G> Authorized<R, G> {
    /// Check the actual factory before HEAD, then check the returned reader
    /// again. Dropping the lease on either failure releases this claim.
    pub async fn open(
        source: &impl PinnedSource<Reader = R>,
        object: ReadObject,
        lease: G,
    ) -> Result<Self, Outcome> {
        let (mount, generation) = source.origin();
        if object.generation() != generation {
            return Err(Outcome::RtStale);
        }
        if !object.matches_mount(mount) {
            return Err(Outcome::RtDenied);
        }
        let reader = source.open(object.target()).await.map_err(source_failure)?;
        Self::bind(mount, generation, object, reader, lease)
    }

    /// Only the trusted open callback can attach a local writer. Never
    /// perform a second stat or synthesize a modification time.
    #[cfg(feature = "read-through-poc")]
    pub fn try_fill(
        &mut self,
        budget: &std::sync::Arc<FillBudget>,
    ) -> Option<(ReadObject, i64, Fill)> {
        let mtime = self.reader.status().mtime;
        if mtime <= 0 || self.fill.is_some() {
            return None;
        }
        let (tx, rx) = budget.try_start(self.object.length())?;
        self.fill = Some(tx);
        Some((self.object.clone(), mtime, rx))
    }

    pub fn bind(
        mount: &EligibleMount,
        generation: u64,
        object: ReadObject,
        reader: R,
        lease: G,
    ) -> Result<Self, Outcome> {
        if object.generation() != generation || reader.origin().1 != generation {
            return Err(Outcome::RtStale);
        }
        if !object.matches(mount, generation, &reader) {
            return Err(Outcome::RtDenied);
        }
        Ok(Self {
            reader,
            object,
            _lease: lease,
            #[cfg(feature = "read-through-poc")]
            fill: None,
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

/// Classify before conversion to the wire format. Unknown source failures
/// are terminal, including a premature EOF when assembling a full frame.
pub fn source_failure(err: FsError) -> Outcome {
    match err {
        FsError::Expired(_) | FsError::FileNotFound(_) => Outcome::RtSourceChanged,
        FsError::IO(e) if e.source.kind() == std::io::ErrorKind::PermissionDenied => {
            Outcome::RtDenied
        }
        FsError::Timeout(_) => Outcome::RtBypass,
        _ => Outcome::RtSourceError,
    }
}

// Use only between frames. Never retry a partial send.
async fn reject(
    io: &mut RpcFrame,
    req: &Message,
    offset: i64,
    reason: Outcome,
    deadline: Instant,
) -> FsResult<()> {
    let frame = reply(req, reason, offset, None, false, DataSlice::Empty);
    timeout_at(deadline, io.send(frame)).await??;
    Ok(())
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
    let deadline = Instant::now() + lifetime;
    let limit = || deadline.min(Instant::now() + idle);
    let Ok(mut cmd) = parse(&req, 0, 0) else {
        return reject(io, &req, 0, Outcome::RtInvalid, limit()).await;
    };
    if req.request_status() != RequestStatus::Open
        || !(1..=READ_THROUGH_MAX_FRAME).contains(&cmd.size)
    {
        return reject(io, &req, 0, Outcome::RtInvalid, limit()).await;
    }
    let Some(ticket) = cmd.ticket.take().filter(|v| !v.is_empty()) else {
        return reject(io, &req, 0, Outcome::RtInvalid, limit()).await;
    };
    let id = req.req_id();
    let cap = cmd.size;
    let Some(_permits) = budget.try_enter(cap) else {
        #[cfg(feature = "read-through-poc")]
        curvine_client_core::block::read_through_metrics::event("read_budget_full");
        return reject(io, &req, 0, Outcome::RtBusy, limit()).await;
    };
    let mut obj = match timeout_at(limit(), claim(ticket)).await? {
        Ok(v) => v,
        Err(reason) => {
            let reason = if reason == Outcome::RtAccepted {
                Outcome::RtInvalid
            } else {
                reason
            };
            return reject(io, &req, 0, reason, limit()).await;
        }
    };
    let mut pos = 0;
    let mut seq = 0i32;
    loop {
        if req.req_id() != id || cmd.size > cap {
            return reject(io, &req, pos, Outcome::RtInvalid, limit()).await;
        }
        if req.request_status() == RequestStatus::Complete && seq > 0 && cmd.size == 0 {
            if let Err(e) = timeout_at(limit(), obj.reader.complete()).await? {
                return reject(io, &req, pos, source_failure(e), limit()).await;
            }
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
            return reject(io, &req, pos, Outcome::RtInvalid, limit()).await;
        }
        let data = match timeout_at(limit(), read_frame(&mut obj.reader, cmd.size as usize)).await?
        {
            Ok(data) => data,
            Err(e) => return reject(io, &req, pos, source_failure(e), limit()).await,
        };
        let next = pos + cmd.size as i64;
        let eof = next == obj.object.length();
        if eof {
            if let Err(e) = timeout_at(limit(), obj.reader.complete()).await? {
                return reject(io, &req, pos, source_failure(e), limit()).await;
            }
        }
        #[cfg(feature = "read-through-poc")]
        let pending = obj.fill.take().and_then(|tx| tx.prepare(pos, &data, eof));
        let frame = reply(
            &req,
            Outcome::RtAccepted,
            pos,
            (seq == 0).then(|| obj.object.etag().to_owned()),
            eof,
            data,
        );
        #[cfg(not(feature = "read-through-poc"))]
        timeout_at(limit(), io.send(frame)).await??;
        #[cfg(feature = "read-through-poc")]
        {
            obj.fill = deliver(pending, async {
                timeout_at(limit(), io.send(frame)).await??;
                Ok(())
            })
            .await?;
        }
        if eof {
            return Ok(());
        }
        pos = next;
        seq = seq.checked_add(1).ok_or_else(invalid)?;
        req = timeout_at(limit(), io.receive()).await??;
        let Ok(next_command) = parse(&req, seq, pos) else {
            return reject(io, &req, pos, Outcome::RtInvalid, limit()).await;
        };
        cmd = next_command;
        if cmd.ticket.is_some() {
            return reject(io, &req, pos, Outcome::RtInvalid, limit()).await;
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

#[cfg(feature = "read-through-poc")]
async fn deliver(
    pending: Option<super::cache_writer::Pending>,
    send: impl Future<Output = FsResult<()>>,
) -> FsResult<Option<Producer>> {
    send.await?;
    Ok(pending.and_then(|p| p.sent()))
}

#[cfg(feature = "read-through-poc")]
#[tokio::test]
async fn read_through_final_send_failure_never_delivers_eof() {
    let budget = std::sync::Arc::new(FillBudget::default());
    for cancel in [true, false] {
        let (tx, mut rx) = budget.try_start(1).unwrap();
        let pending = tx.prepare(0, &DataSlice::from_str("a"), true);
        if cancel {
            let send = deliver(pending, std::future::pending());
            assert!(timeout(Duration::from_millis(10), send).await.is_err());
        } else {
            assert!(deliver(pending, async { Err(invalid()) }).await.is_err());
        }
        assert_eq!(budget.in_use(), 0);
        assert!(
            tokio::task::spawn_blocking(move || rx.drain(|_, _| panic!()))
                .await
                .unwrap()
                .is_err()
        );
    }
}
