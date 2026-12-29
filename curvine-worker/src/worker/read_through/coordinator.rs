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

//! A single background job owns the write permit through result confirmation.
use super::cache_writer::Fill;
use crate::block::BlockStore;
use curvine_client_core::block::read_through_metrics as rt;
use curvine_client_core::block::{
    read_through::ReadFailure,
    read_through_control::{Peer, IDLE},
};
use curvine_error::FsError;
use curvine_model::ProtoUtils;
use curvine_proto::{RtControl, RtOp, RtPublication, RtReceipt};
use tokio::time::{sleep, Duration, Instant};

pub(super) async fn write(
    peer: Peer,
    store: BlockStore,
    mut prepare: RtControl,
    mtime: i64,
    mut fill: Fill,
    deadline: Instant,
) {
    let Some(verified) = prepare.verified.as_ref() else {
        return;
    };
    let (length, etag) = (verified.length, verified.version.clone());
    let _total = rt::timer("writer");
    let start = Instant::now();
    let preparation = rt::timer("allocation_wait");
    // Reuse the original ticket on a lost reply. A second allocation is forbidden.
    let mut reply = peer.call(prepare.clone()).await;
    if matches!(
        reply,
        Err(ReadFailure::Busy | ReadFailure::Stale | ReadFailure::Denied)
    ) {
        rt::event("prepare_refused");
        // Explicit first refusal: no earlier Prepare could have succeeded.
        return;
    }
    if matches!(reply, Err(ReadFailure::Unavailable)) {
        reply = peer.call(prepare.clone()).await;
    }
    // The permit and all deadlines belong to the first request. No writer
    // starts until the exact AddBlock has been applied on this leader.
    while let Ok(response) = &reply {
        if response.prepare_pending != Some(true) {
            break;
        }
        if prepare.leader_term.is_none() || response.block.is_some() || response.attempt.is_some() {
            reply = Err(ReadFailure::Invalid);
            break;
        }
        reply = tokio::time::timeout_at(deadline, async {
            sleep(Duration::from_millis(20)).await;
            peer.call(prepare.clone()).await
        })
        .await
        .unwrap_or(Err(ReadFailure::Unavailable));
    }
    drop(preparation);
    let allocation = reply.ok().and_then(|r| {
        Some((
            r.block?,
            r.attempt.filter(|id| !id.is_empty())?,
            r.remaining_ms?,
        ))
    });
    let Some((block, id, left)) = allocation else {
        // No disk job was spawned. A lost reply may still have allocated a block.
        drop(fill);
        prepare.op = RtOp::RtAbandonPrepare as i32;
        prepare.verified = None;
        let result = peer.call(prepare.clone()).await;
        let result = if matches!(result, Err(ReadFailure::Unavailable)) {
            peer.call(prepare).await
        } else {
            result
        };
        if result.is_err() {
            log::warn!("read-through unstarted fill could not be retired");
        }
        return;
    };
    prepare.attempt = id;
    prepare.verified = None;
    let deadline = deadline.min(start + Duration::from_millis(left.min(30000)));
    let worker = peer.worker();
    let mut block = ProtoUtils::extend_block_from_pb(block);
    block.len = length;
    let joined = tokio::task::spawn_blocking(move || {
        let _disk = rt::timer("disk_stream");
        let result = fill.write_block_if(&store, worker, &block, || {
            if Instant::now() >= deadline {
                return Err(FsError::invalid_argument("expired read-through writer"));
            }
            Ok(())
        });
        (fill, result)
    })
    .await;
    // Losing the join result is not evidence that the disk task has stopped.
    let Ok((_permit, written)) = joined else {
        return;
    };
    let meta = match written {
        Ok(m) if Instant::now() < deadline => m,
        _ => {
            abort(&peer, prepare).await;
            return;
        }
    };
    let _confirm = rt::timer("confirm");
    prepare.op = RtOp::RtCommit as i32;
    prepare.receipt = Some(RtReceipt {
        block: meta.id(),
        storage: meta.storage_type().into(),
        offset: 0,
        contiguous: meta.len(),
        eof: true,
        closed: true,
        etag,
        mtime,
    });
    crate::fault_point! {
        async,
        name: "worker.read_through.before_commit",
        description: "After disk close with the fill permit held, before the first Commit",
        context: { "block_id" => meta.id(), "pid" => std::process::id() as i64 },
    }
    #[cfg(feature = "fault-injection")]
    log::info!("D4 receipt worker={} block={}", worker, meta.id());
    let mut answer = peer.call(prepare.clone()).await;
    crate::fault_point! {
        async,
        name: "worker.read_through.before_status",
        description: "After Commit reply and before polling publication",
        context: { "block_id" => meta.id(), "pid" => std::process::id() as i64 },
    }
    let mut status = prepare.clone();
    status.op = RtOp::RtStatus as i32;
    status.receipt = None;
    let mut replayed = false;
    while Instant::now() < deadline {
        match answer {
            Ok(ref msg) if msg.publication == Some(RtPublication::RtPublished as i32) => {
                #[cfg(feature = "fault-injection")]
                log::info!("D4 published worker={} block={}", worker, meta.id());
                return;
            }
            Ok(ref msg)
                if msg
                    .publication
                    .is_some_and(|x| x != RtPublication::RtUnknown as i32) =>
            {
                return
            }
            Err(ReadFailure::Stale | ReadFailure::Invalid) => {
                abort(&peer, status).await;
                return;
            }
            _ => {}
        }
        sleep(Duration::from_millis(50)).await;
        let lost = matches!(answer, Err(ReadFailure::Unavailable));
        answer = peer.call(status.clone()).await;
        if lost
            && !replayed
            && answer
                .as_ref()
                .is_ok_and(|r| r.publication == Some(RtPublication::RtUnknown as i32))
            && Instant::now() < deadline
        {
            replayed = true;
            answer = peer.call(prepare.clone()).await;
        }
    }
    // An unknown publish is deliberately retained by the master.
    rt::event("unconfirmed");
    log::warn!("read-through publication not confirmed before deadline");
}

async fn abort(peer: &Peer, mut msg: RtControl) {
    rt::event("writer_abort");
    msg.op = RtOp::RtAbort as i32;
    msg.receipt = None;
    if peer.call(msg.clone()).await.is_err() {
        let _ = tokio::time::timeout(IDLE, peer.call(msg)).await;
    }
}
