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

//! Leader-local coordinator for the read-through writers.
//! The connection decides the role. No worker or client can construct an Attempt.
use super::{
    attempt::{Attempt, Epoch},
    authority::{serving_term, ReadView},
    registry::Registry,
    Grants,
};
use crate::master::fs::{
    cache_publish::{Publication, Receipt},
    MasterFilesystem,
};
use curvine_client_core::block::read_through_control::{IDLE, LIFE};
use curvine_client_core::block::read_through_metrics as rt;
use curvine_client_core::block::read_through_tuning::Tuning;
use curvine_config::read_through::{EligibleMount, PocConfig};
use curvine_error::FsError;
use curvine_fs_api::RpcCode;
use curvine_model::ProtoUtils;
use curvine_proto::{
    AcquireReadThroughRequest as Request, AcquireReadThroughResponse as Reply, ExtendedBlockProto,
    ReadThroughMiss, ReadThroughOutcome as Why, RtControl, RtOp, RtPublication as Pub, RtReceipt,
    RtResponse, READ_THROUGH_PROTOCOL,
};
use curvine_rpc::{
    handler::{Frame, RpcFrame},
    message::{MessageBuilder, RequestStatus},
    read_through_auth::{Key, Pair},
};
use parking_lot::Mutex;
use std::{collections::HashMap, io, sync::Arc, time::Instant};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

type Result<T> = std::result::Result<T, Why>;
const DOMAIN: &str = "dedicated-read-through";
const MAX: usize = 4096;

struct Prepared {
    attempt: Attempt,
    ticket: String,
    inode: i64,
    block: ExtendedBlockProto,
    until: Instant,
    receipt: Option<RtReceipt>,
    write_granted: bool,
}

struct Done {
    worker: u32,
    id: String,
    session: String,
    inode: i64,
    path: String,
    receipt: Option<RtReceipt>,
    result: Pub,
}

#[cfg(test)]
type ReplyCut = Box<dyn FnMut(&RtControl, &RtResponse) -> bool + Send>;

pub(crate) struct Control {
    #[cfg(test)]
    pub(crate) drop_reply: Option<ReplyCut>,
    #[cfg(test)]
    pub(crate) test_limits: Option<Arc<curvine_config::read_through_tuning::Limits>>,
    #[cfg(test)]
    pub(crate) admission_clock: Option<Box<dyn Fn(Instant) -> Instant + Send>>,
    fs: MasterFilesystem,
    mount: EligibleMount,
    worker: u32,
    session: String,
    registry: Option<Registry>,
    tuning: Tuning,
    pressure: Arc<std::sync::atomic::AtomicBool>,
    issue_rate: super::admission::Bucket,
    fill_rate: super::admission::Bucket,
    done_expiry: std::collections::BTreeSet<(Instant, String)>,
    grants: Grants,
    active: HashMap<String, Prepared>,
    done: HashMap<String, Done>,
}
impl Control {
    pub(crate) fn new(fs: MasterFilesystem, mount: EligibleMount, worker: u32) -> Self {
        Self {
            fs,
            mount,
            worker,
            session: String::new(),
            #[cfg(test)]
            drop_reply: None,
            #[cfg(test)]
            test_limits: None,
            #[cfg(test)]
            admission_clock: None,
            registry: None,
            tuning: Tuning::default(),
            pressure: Default::default(),
            issue_rate: Default::default(),
            fill_rate: Default::default(),
            done_expiry: Default::default(),
            grants: Grants::new(MAX, LIFE).unwrap(),
            active: HashMap::new(),
            done: HashMap::new(),
        }
    }

    pub(crate) fn cluster(
        fs: MasterFilesystem,
        mount: EligibleMount,
        topology: curvine_config::read_through::Topology,
    ) -> Self {
        let mut c = Self::new(fs, mount, 0);
        c.registry = Some(Registry::new(topology));
        c
    }
    fn scope(&self) -> Result<ReadThroughMiss> {
        let (scope, paused) = self.inspect_scope()?;
        if paused {
            return Err(Why::RtStale);
        }
        Ok(scope)
    }

    fn inspect_scope(&self) -> Result<(ReadThroughMiss, bool)> {
        let term = serving_term(&self.fs.master_monitor).ok_or(Why::RtStale)?;
        let (generation, paused) = self.fs.poc_access(&self.mount).map_err(|_| Why::RtStale)?;
        Ok((
            ReadThroughMiss {
                term,
                generation,
                block_size: self.mount.block_size(),
                mount_id: self.mount.info().mount_id,
                fingerprint: self.mount.fingerprint().into(),
            },
            paused,
        ))
    }

    fn check_worker(&self, id: u32, session: &str) -> Result<()> {
        if session.is_empty() {
            return Err(Why::RtDenied);
        }
        let wm = self.fs.worker_manager.read();
        let worker = wm
            .get_worker(id)
            .filter(|w| w.is_live())
            .ok_or(Why::RtBusy)?;
        if self
            .registry
            .as_ref()
            .is_some_and(|r| !r.matches(&worker.address))
            || worker.worker_session_id != session
        {
            return Err(Why::RtDenied);
        }
        Ok(())
    }

    fn read_view<'a>(
        &self,
        req: &'a Request,
        mount: &'a EligibleMount,
        worker: u32,
        session: &'a str,
        scope: ReadThroughMiss,
    ) -> Result<ReadView<'a>> {
        if scope != req.miss {
            return Err(Why::RtStale);
        }
        self.mount.source_path(&req.path).ok_or(Why::RtDenied)?;
        let cached = match self.fs.file_status(&req.path) {
            Ok(s) if s.is_complete && !s.is_dir => true,
            Ok(_) => return Err(Why::RtBusy),
            Err(FsError::FileNotFound(_)) => false,
            Err(_) => return Err(Why::RtDenied),
        };
        Ok(ReadView {
            serving_term: Some(scope.term),
            generation: scope.generation,
            mount,
            principal: Some(DOMAIN),
            target: &req.path,
            version: &req.version,
            length: req.length,
            cached,
            worker,
            session,
        })
    }

    fn worker_full(&self, worker: u32, limit: usize) -> bool {
        self.active
            .values()
            .filter(|a| a.attempt.worker() == worker)
            .count()
            >= limit
    }

    pub(crate) fn acquire(&mut self, r: &Request) -> Result<Reply> {
        let now = Instant::now();
        self.grants.expire(now);
        let limits = self.tuning.get();
        #[cfg(test)]
        let limits = self.test_limits.clone().unwrap_or(limits);
        self.grants.capacity = limits.grants;
        if limits.revision != 0 {
            self.grants.byte_limit = limits.grant_mib << 20;
        }
        let previous = self
            .grants
            .requests
            .get(&(DOMAIN.into(), r.request_id))
            .and_then(|t| self.grants.entries.get(t));
        let fresh = previous.is_none();
        let (scope, paused) = self.inspect_scope()?;
        if paused {
            if !fresh || r.miss != scope {
                return Err(Why::RtStale);
            }
            curvine_config::read_through::ReadObject::resolve(
                &self.mount,
                scope.generation,
                &r.path,
                r.length,
                &r.version,
            )
            .ok_or(Why::RtDenied)?;
            return Err(Why::RtBypass);
        }
        if fresh && !self.issue_rate.allow(now, &limits, &self.pressure, false) {
            return Err(Why::RtBusy);
        }
        let (id, session) = match (&self.registry, previous) {
            (Some(reg), Some(e)) if reg.live(e.grant.worker, &e.grant.session, now) => {
                (e.grant.worker, e.grant.session.clone())
            }
            (Some(_), Some(_)) => return Err(Why::RtStale),
            (Some(reg), None) => reg
                .choose(&self.fs, &self.mount, now, |worker| {
                    self.worker_full(worker, limits.worker_writers)
                })
                .ok_or(Why::RtBusy)?,
            (None, _) => (self.worker, self.session.clone()),
        };
        self.check_worker(id, &session).map_err(|_| Why::RtBusy)?;
        let m = self.mount.clone();
        let v = self.read_view(r, &m, id, &session, scope)?;
        let reply = v.acquire(&mut self.grants, Instant::now(), r);
        rt::gauge("grants_used", self.grants.entries.len());
        if fresh && reply.grant.is_none() {
            rt::event(if self.grants.entries.len() >= self.grants.capacity {
                "grants_full"
            } else {
                "grant_refused"
            });
        }
        if fresh && reply.grant.is_some() {
            rt::event("granted");
            if let Some(reg) = &mut self.registry {
                reg.cursor = id;
            }
        }
        Ok(reply)
    }

    fn claim(&mut self, q: &RtControl) -> Result<RtResponse> {
        let ticket = &q.ticket;
        let req = self
            .grants
            .entries
            .get(ticket)
            .ok_or(Why::RtStale)?
            .request
            .clone();
        let m = self.mount.clone();
        let v = self.read_view(&req, &m, q.worker, &q.session, self.scope()?)?;
        v.claim(&mut self.grants, Instant::now(), ticket)?;
        let mut reply = ok();
        reply.request = Some(req);
        Ok(reply)
    }

    #[cfg(test)]
    pub(crate) fn writer(&self, worker: u32) -> &Attempt {
        &self
            .active
            .values()
            .find(|p| p.attempt.worker() == worker)
            .unwrap()
            .attempt
    }

    #[cfg(test)]
    pub(crate) fn expire_write(&mut self) {
        let a = self.active.values_mut().next().unwrap();
        a.until = Instant::now();
        self.fs.expire_writer(&a.attempt);
    }

    #[cfg(test)]
    pub(crate) fn expire_reads(&mut self) {
        self.grants.expire(Instant::now() + LIFE);
    }

    fn prepare(&mut self, q: &RtControl) -> Result<RtResponse> {
        let now = Instant::now();
        self.grants.expire(now);
        let _time = rt::timer("prepare");
        self.expire_done(now);
        let limits = self.tuning.get();
        #[cfg(test)]
        let limits = self.test_limits.clone().unwrap_or(limits);
        let e = self.grants.entries.get(&q.ticket).ok_or(Why::RtStale)?;
        if !e.claimed
            || e.finished
            || e.grant.worker != q.worker
            || e.grant.session != q.session
            || Some(&e.request) != q.verified.as_ref()
            || self.done.contains_key(&q.ticket)
        {
            return Err(Why::RtStale);
        }
        let until = e.until;
        if now >= until {
            return Err(Why::RtStale);
        }
        if let Some(a) = self.active.get(&q.ticket) {
            if a.attempt.worker() != q.worker || a.attempt.session != q.session {
                rt::event("writer_busy");
                return Err(Why::RtBusy);
            }
            if self.fs.fill_phase(&a.attempt).is_err() {
                self.revoke_unissued(&q.ticket);
                return Err(Why::RtStale);
            }
        } else {
            if self.worker_full(q.worker, limits.worker_writers) {
                rt::event("worker_writers_full");
                return Err(Why::RtBusy);
            }
            if self.active.len() >= limits.global_writers {
                rt::event("writers_full");
                return Err(Why::RtBusy);
            }
            if !self.fill_rate.allow(now, &limits, &self.pressure, true) {
                return Err(Why::RtBusy);
            }
            if self.done.len() + self.active.len() >= limits.done_records {
                rt::event("done_full");
                return Err(Why::RtBusy);
            }
            let view =
                self.read_view(&e.request, &self.mount, q.worker, &q.session, self.scope()?)?;
            let a = self
                .fs
                .claim_fill_with_limits(&view, &e.request, Some(&limits))
                .map_err(|_| Why::RtBusy)?;
            let allocated = self
                .fs
                .begin_stage(&a)
                .and_then(|id| self.fs.allocate_stage_block(&a).map(|b| (id, b)));
            let (inode, located) = match allocated {
                Ok((id, b))
                    if b.locs.len() == 1 && b.locs[0].worker_id == q.worker && !b.has_spdk =>
                {
                    (id, b)
                }
                _ => {
                    let _ = self.fs.abort_stage(&a);
                    return Err(Why::RtBusy);
                }
            };
            rt::event("allocated");
            rt::gauge("writers_active", self.active.len() + 1);
            self.active.insert(
                q.ticket.clone(),
                Prepared {
                    attempt: a,
                    ticket: q.ticket.clone(),
                    inode,
                    block: ProtoUtils::extend_block_to_pb(located.block),
                    until,
                    receipt: None,
                    write_granted: false,
                },
            );
        }
        let a = self.active.get_mut(&q.ticket).ok_or(Why::RtStale)?;
        let mut reply = ok();
        let ready = self.fs.allocation_ready(&a.attempt, a.block.id);
        let now = Instant::now();
        #[cfg(test)]
        let now = self
            .admission_clock
            .as_ref()
            .map_or(now, |clock| clock(a.until));
        if ready.is_err() || (self.registry.is_some() && now >= a.until) {
            self.revoke_unissued(&q.ticket);
            return Err(Why::RtStale);
        }
        if matches!(ready, Ok(false)) {
            reply.prepare_pending = Some(true);
            return Ok(reply);
        }
        #[cfg(feature = "fault-injection")]
        if self.registry.is_some() {
            log::info!(
                "D4 ready request={} term={} worker={} inode={} block={}",
                e.request.request_id,
                e.request.miss.term,
                q.worker,
                a.inode,
                a.block.id
            );
            #[cfg(feature = "fault-injection")]
            crate::fault_point! {
            sync,
            name: "master.read_through.after_add",
            description: "Before releasing an applied allocation",
            context: { "block_id" => a.block.id, "pid" => std::process::id() as i64 },
            }
        }
        // Sending a reply can fail after delivery. Never reset this bit.
        if self.registry.is_some() && self.fs.authorize_writer(&a.attempt, a.until).is_err() {
            self.revoke_unissued(&q.ticket);
            return Err(Why::RtStale);
        }
        a.write_granted = true;
        reply.block = Some(a.block.clone());
        reply.attempt = Some(a.attempt.id().into());
        reply.remaining_ms = Some(
            a.until
                .saturating_duration_since(Instant::now())
                .as_millis() as u64,
        );
        Ok(reply)
    }

    // Serialized with prepare. A cancellation that wins the race must
    // fence a late prepare even when no allocation has been observed yet.
    fn abandon_prepare(&mut self, q: &RtControl) -> Result<RtResponse> {
        if q.ticket.is_empty()
            || !q.attempt.is_empty()
            || q.receipt.is_some()
            || q.verified.is_some()
        {
            return Err(Why::RtInvalid);
        }
        if let Some(done) = self.done.get(&q.ticket) {
            if done.worker != q.worker
                || done.session != q.session
                || done.receipt.is_some()
                || done.result != Pub::RtStaleResult
            {
                return Err(Why::RtStale);
            }
            return Ok(publication(done.result));
        }
        if let Some(a) = self.active.get(&q.ticket).filter(|a| a.ticket == q.ticket) {
            // The read grant may already have expired. The attempt still
            // pins the writer until its original owner certifies no write.
            if a.attempt.worker() != q.worker
                || a.attempt.session != q.session
                || a.receipt.is_some()
                || !self.fs.abort_stage(&a.attempt).map_err(|_| Why::RtStale)?
            {
                return Err(Why::RtStale);
            }
            self.retire(&q.ticket, Pub::RtStaleResult);
        } else if !self.grants.entries.get(&q.ticket).is_some_and(|e| {
            e.claimed && e.grant.worker == q.worker && e.grant.session == q.session
        }) {
            return Err(Why::RtStale);
        }
        self.grants.finish(&q.ticket);
        Ok(publication(Pub::RtStaleResult))
    }

    fn complete(&mut self, op: RtOp, q: &RtControl) -> Result<RtResponse> {
        if let Some(done) = self.done.get(&q.ticket) {
            if done.id != q.attempt
                || done.worker != q.worker
                || done.session != q.session
                || (op == RtOp::RtCommit && done.receipt != q.receipt)
            {
                return Err(Why::RtStale);
            }
            if done.result == Pub::RtPublished
                && !self
                    .fs
                    .file_status(&done.path)
                    .is_ok_and(|s| s.id == done.inode && s.is_complete)
            {
                return Err(Why::RtStale);
            }
            return Ok(publication(done.result));
        }
        let a = self
            .active
            .get_mut(&q.ticket)
            .filter(|a| {
                a.ticket == q.ticket
                    && a.attempt.id() == q.attempt
                    && a.attempt.worker() == q.worker
                    && a.attempt.session == q.session
            })
            .ok_or(Why::RtStale)?;
        let _time = rt::timer("complete");
        let result = if op == RtOp::RtAbort {
            if a.receipt.is_some() {
                return Err(Why::RtStale);
            }
            // Abort certifies that the blocking writer has joined. An expired
            // attempt can already be invalidated by a concurrent Free.
            self.fs.abort_stage(&a.attempt).map_err(|_| Why::RtStale)?;
            Pub::RtStaleResult
        } else {
            let until = a.until;
            let expired = std::cell::Cell::new(false);
            // Both callbacks run under the namespace guard. The internal
            // Attempt starts later and cannot extend the original grant.
            let admit = || {
                let now = Instant::now();
                #[cfg(test)]
                let now = self
                    .admission_clock
                    .as_ref()
                    .map_or(now, |clock| clock(until));
                if now >= until {
                    expired.set(true);
                    return Err(FsError::common("expired read-through grant"));
                }
                Ok(())
            };
            if op == RtOp::RtCommit {
                let r = q.receipt.as_ref().ok_or(Why::RtInvalid)?;
                if let Some(old) = &a.receipt {
                    if old != r {
                        return Err(Why::RtInvalid);
                    }
                } else {
                    if curvine_proto::StorageTypeProto::from_i32(r.storage).is_none() {
                        return Err(Why::RtStale);
                    }
                    let sealed = self.fs.seal_stage_if(
                        &a.attempt,
                        Receipt {
                            block: r.block,
                            worker: q.worker,
                            session: q.session.clone(),
                            storage: r.storage.into(),
                            offset: r.offset,
                            contiguous: r.contiguous,
                            eof: r.eof,
                            closed: r.closed,
                            etag: r.etag.clone(),
                            ufs_mtime: r.mtime,
                        },
                        admit,
                    );
                    if sealed.is_err() && !expired.get() {
                        return Err(Why::RtStale);
                    }
                    a.receipt = Some(r.clone());
                    #[cfg(feature = "fault-injection")]
                    crate::fault_point! {
                    sync,
                    name: "master.read_through.after_seal",
                    description: "After sealing the stage and before publication",
                    context: { "block_id" => r.block, "pid" => std::process::id() as i64 },
                    }
                }
            }
            if a.receipt.is_none() {
                return Ok(publication(Pub::RtUnknown));
            }
            // Status can start a rename too. Confirmation of an existing
            // intent never calls admit, even after the original deadline.
            let published = (!expired.get()).then(|| self.fs.publish_stage_if(&a.attempt, admit));
            match published {
                Some(Ok(Publication::Published | Publication::AlreadyPublished)) => {
                    Pub::RtPublished
                }
                Some(Ok(Publication::Conflict)) => Pub::RtConflict,
                Some(Ok(Publication::Stale)) => Pub::RtStaleResult,
                // The checked receipt certifies writer exit. Only an explicit
                // pre-mutation deadline failure permits local abandonment.
                _ if expired.get() && self.fs.abort_stage(&a.attempt).unwrap_or(false) => {
                    Pub::RtStaleResult
                }
                _ => return Ok(publication(Pub::RtUnknown)),
            }
        };
        self.retire(&q.ticket, result);
        Ok(publication(result))
    }

    // Only called under the listener lock, after validating the original
    // ticket or from the sweep of this exact active attempt.
    fn revoke_unissued(&mut self, ticket: &str) {
        let Some(a) = self.active.get(ticket) else {
            return;
        };
        if self.registry.is_some()
            && !a.write_granted
            && a.receipt.is_none()
            && self.fs.abort_unissued(&a.attempt).unwrap_or(false)
        {
            self.grants.finish(&a.ticket);
            self.retire(ticket, Pub::RtStaleResult);
        }
    }

    // Serialized with Commit and Status by the listener. Never retire a writer on
    // expiry, a missing replica, or the local pre-application of a rename.
    fn expire_done(&mut self, now: Instant) {
        for _ in 0..256 {
            if self.done_expiry.first().is_none_or(|(at, _)| *at > now) {
                break;
            }
            let (_, ticket) = self.done_expiry.pop_first().unwrap();
            self.done.remove(&ticket);
        }
    }
    pub(crate) fn reconcile(&mut self) {
        let now = Instant::now();
        self.grants.expire(now);
        self.expire_done(now);
        rt::gauge("grants_used", self.grants.entries.len());
        rt::gauge("grant_bytes", self.grants.charged);
        rt::gauge("completed", self.done.len());
        if self.registry.is_none() {
            return;
        }
        for ticket in &self.active.keys().cloned().collect::<Vec<_>>() {
            let a = &self.active[ticket];
            if !a.write_granted && Instant::now() >= a.until {
                self.revoke_unissued(ticket);
            } else if a.receipt.is_some() {
                match self.fs.confirm_publication(&a.attempt) {
                    Ok(Publication::Published) => self.retire(ticket, Pub::RtPublished),
                    Ok(Publication::Unknown) => {}
                    _ => log::warn!("read-through publication proof unavailable; retaining writer"),
                }
            }
        }
        let _ = self.fs.check_fill_writers();
    }

    // Only called after matching the ticket under the control lock.
    fn retire(&mut self, ticket: &str, result: Pub) {
        let a = self
            .active
            .remove(ticket)
            .expect("validated active attempt");
        #[cfg(feature = "fault-injection")]
        log::info!(
            "D4 retired worker={} block={} outcome={:?}",
            a.attempt.worker(),
            a.block.id,
            result
        );
        rt::event(if result == Pub::RtPublished {
            "published"
        } else {
            "retired_unpublished"
        });
        rt::gauge("writers_active", self.active.len());
        self.done_expiry.insert((a.until, a.ticket.clone()));
        self.done.insert(
            a.ticket,
            Done {
                worker: a.attempt.worker(),
                id: a.attempt.id().to_owned(),
                session: a.attempt.session.clone(),
                inode: a.inode,
                path: a.attempt.object().target().to_owned(),
                receipt: a.receipt,
                result,
            },
        );
    }

    pub(crate) fn dispatch(&mut self, role: Pair, q: &RtControl) -> Result<RtResponse> {
        use RtOp::*;
        let op = RtOp::from_i32(q.op).ok_or(Why::RtInvalid)?;
        if self.registry.is_some() {
            if q.protocol != curvine_proto::READ_THROUGH_CLUSTER_PROTOCOL
                || (role == Pair::ClientMaster && q.worker != 0)
            {
                return Err(Why::RtDenied);
            }
            if !matches!(op, RtRegister | RtSnapshot) && q.leader_term != Some(self.scope()?.term) {
                return Err(Why::RtStale);
            }
        } else if q.protocol != READ_THROUGH_PROTOCOL || q.worker != self.worker {
            return Err(Why::RtDenied);
        }
        if op == RtSnapshot && role == Pair::ClientMaster {
            let (scope, paused) = self.inspect_scope()?;
            if paused {
                return Err(Why::RtBypass);
            }
            let mut r = ok();
            r.scope = Some(scope);
            return Ok(r);
        }
        if role != Pair::WorkerMaster {
            return Err(Why::RtDenied);
        }
        // Only registration may retry a missing ordinary heartbeat.
        // Never accept an old session in place of a live replacement.
        self.check_worker(q.worker, &q.session).map_err(|why| {
            if op == RtRegister {
                why
            } else {
                Why::RtDenied
            }
        })?;
        if op == RtRegister {
            let mut r = ok();
            r.scope = Some(self.scope()?);
            if let Some(reg) = &mut self.registry {
                #[cfg(feature = "fault-injection")]
                log::info!(
                    "D4 registered worker={} term={}",
                    q.worker,
                    r.scope.as_ref().unwrap().term
                );
                reg.refresh(q.worker, &q.session, Instant::now())
            } else {
                self.session.clone_from(&q.session);
            }
            return Ok(r);
        }
        if !self
            .registry
            .as_ref()
            .map_or(q.session == self.session, |r| {
                r.live(q.worker, &q.session, Instant::now())
            })
        {
            return Err(Why::RtStale);
        }
        match op {
            RtClaim => self.claim(q),
            RtPrepare => self.prepare(q),
            RtAbandonPrepare => self.abandon_prepare(q),
            RtCommit | RtStatus | RtAbort => self.complete(op, q),
            RtFinish => {
                if !self.grants.entries.get(&q.ticket).is_some_and(|e| {
                    e.grant.worker == q.worker && e.grant.session == q.session && e.claimed
                }) {
                    return Err(Why::RtStale);
                }
                self.grants.finish(&q.ticket);
                Ok(ok())
            }
            _ => Err(Why::RtDenied),
        }
    }
}

fn ok() -> RtResponse {
    RtResponse {
        outcome: Why::RtAccepted as i32,
        ..Default::default()
    }
}
fn publication(p: Pub) -> RtResponse {
    RtResponse {
        publication: Some(p as i32),
        ..ok()
    }
}

struct ListenerState {
    pressure: Arc<std::sync::atomic::AtomicBool>,
    tuning: Tuning,
    fs: MasterFilesystem,
    cfg: Option<PocConfig>,
    epoch: Option<Epoch>,
    active: Option<Control>,
    cursor: Option<String>,
    blocked: bool,
}
impl ListenerState {
    fn ready(&mut self) -> Result<&mut Control> {
        if let Some(cfg) = &self.cfg {
            let epoch = self.fs.serving_epoch().ok();
            if epoch != self.epoch {
                self.epoch = epoch;
                self.active = None;
                self.cursor = None;
                self.blocked = false;
            }
            let epoch = epoch.ok_or(Why::RtBypass)?;
            if self.active.is_none() {
                let mount = self.fs.start_poc(cfg, LIFE).map_err(|_| {
                    if !self.blocked {
                        log::warn!(
                            "read-through paused: unverified mount or unresolved staging term={}",
                            epoch.term
                        );
                        self.blocked = true;
                        super::admission::FillHealth::ActivationFailed.report();
                    }
                    if self.fs.paused_staging(cfg, epoch).unwrap_or(false) {
                        Why::RtBypass
                    } else {
                        Why::RtStale
                    }
                })?;
                if self.fs.serving_epoch().ok() != Some(epoch) {
                    return Err(Why::RtBypass);
                }
                self.active = Some(Control::cluster(
                    self.fs.clone(),
                    mount,
                    cfg.topology.clone().ok_or(Why::RtInvalid)?,
                ));
                let active = self.active.as_mut().unwrap();
                active.tuning = self.tuning.clone();
                active.pressure = self.pressure.clone();
                log::info!("read-through serving term={}", epoch.term);
            }
        }
        self.active.as_mut().ok_or(Why::RtBypass)
    }
    fn sweep(&mut self) {
        let Ok(control) = self.ready() else { return };
        control.reconcile();
        if let Ok(result) = self.fs.sweep_stages(self.cursor.take(), 32) {
            self.cursor = result.next;
        }
    }
}

async fn handle(
    socket: TcpStream,
    keys: Arc<Vec<Key>>,
    state: Arc<Mutex<ListenerState>>,
    clients: Arc<std::sync::atomic::AtomicUsize>,
    connections: usize,
) -> Option<()> {
    let (socket, role, bound) = Key::accept_bound(socket, keys.as_ref(), &[]).await.ok()?;
    // Reserve a quarter of authenticated capacity for completion and
    // registration. The legacy endpoint retains its original connection cap.
    struct ClientSlot(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for ClientSlot {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let reserve = || {
        let slot = ClientSlot(clients.clone());
        if slot.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= connections {
            rt::event("client_connections_full");
            return None;
        }
        Some(slot)
    };
    let _client = if role == Pair::ClientMaster {
        Some(reserve()?)
    } else {
        None
    };
    let mut frame = RpcFrame::with_client(socket, 64 << 10);
    let msg = frame.receive().await.ok()?;
    if msg.request_status() != RequestStatus::Rpc || msg.data_len() != 0 || msg.header_len() > 65536
    {
        return None;
    }
    let answer = match RpcCode::from(msg.code()) {
        RpcCode::AcquireReadThrough if role == Pair::ClientMaster => {
            let r = msg.parse_header::<Request>().ok()?;
            #[cfg(feature = "fault-injection")]
            let r_id = r.request_id;
            let reply = tokio::task::spawn_blocking(move || {
                let _time = rt::timer("acquire");
                let mut guard = state.try_lock().ok_or_else(|| {
                    rt::event("control_lock_busy");
                    Why::RtBusy
                })?;
                let reply = guard.ready()?.acquire(&r)?;
                if guard.cfg.is_some() && guard.epoch != guard.fs.serving_epoch().ok() {
                    return Err(Why::RtBypass);
                }
                Ok(reply)
            })
            .await
            .ok()?
            .unwrap_or_else(|why| Reply {
                outcome: why as i32,
                grant: None,
            });
            #[cfg(feature = "fault-injection")]
            if let Some(g) = &reply.grant {
                log::info!(
                    "D4 granted request={} term={} worker={}",
                    r_id,
                    g.term,
                    g.worker
                );
                #[cfg(feature = "fault-injection")]
                crate::fault_point! {
                async,
                name: "master.read_through.after_grant",
                description: "After issuing a grant and before response",
                context: { "block_id" => i64::from(g.worker), "pid" => std::process::id() as i64 },
                }
            }
            MessageBuilder::success_with_header(&msg, reply).build()
        }
        RpcCode::ReadThroughControl => {
            let q = msg.parse_header::<RtControl>().ok()?;
            let _opening = if role == Pair::WorkerMaster
                && matches!(RtOp::from_i32(q.op), Some(RtOp::RtClaim | RtOp::RtPrepare))
            {
                Some(reserve()?)
            } else {
                None
            };
            if bound.is_some_and(|id| q.worker != id) {
                return None;
            }
            #[cfg(feature = "fault-injection")]
            if q.op == RtOp::RtCommit as i32 {
                if let Some(receipt) = &q.receipt {
                    log::info!("read-through commit received for block {}", receipt.block);
                }
            }
            let reply = tokio::task::spawn_blocking(move || {
                let mut guard = state.lock();
                let control = match guard.ready() {
                    Ok(c) => c,
                    Err(why) => {
                        let response = RtResponse {
                            outcome: why as i32,
                            ..Default::default()
                        };
                        #[cfg(feature = "fault-injection")]
                        let response = (response, None);
                        return Some(response);
                    }
                };
                #[cfg(feature = "fault-injection")]
                let active = control
                    .active
                    .get(&q.ticket)
                    .filter(|a| a.ticket == q.ticket)
                    .map(|a| a.block.id);
                let result = control.dispatch(role, &q);
                let result = if guard.cfg.is_some() && guard.epoch != guard.fs.serving_epoch().ok()
                {
                    Err(Why::RtBypass)
                } else {
                    result
                };
                #[cfg(any(test, feature = "fault-injection"))]
                let control = guard.active.as_mut()?;
                let reply = result.unwrap_or_else(|why| RtResponse {
                    outcome: why as i32,
                    ..Default::default()
                });
                #[cfg(test)]
                if control
                    .drop_reply
                    .as_mut()
                    .is_some_and(|cut| cut(&q, &reply))
                {
                    return None;
                }
                // A replay from done can return Published without retiring an attempt.
                #[cfg(feature = "fault-injection")]
                let reply = {
                    let published = active.filter(|_| {
                        !control.active.contains_key(&q.ticket)
                            && matches!(RtOp::from_i32(q.op), Some(RtOp::RtCommit | RtOp::RtStatus))
                            && reply.publication == Some(Pub::RtPublished as i32)
                    });
                    (reply, published)
                };
                Some(reply)
            })
            .await
            .ok()??;
            #[cfg(feature = "fault-injection")]
            let reply = {
                let (response, published) = reply;
                if let Some(block) = published {
                    crate::fault_point! {
                        async,
                        name: "master.read_through.before_published_reply",
                        description: "After the first publication confirmation, before sending the reply",
                        context: { "block_id" => block, "pid" => std::process::id() as i64 },
                    }
                }
                response
            };
            MessageBuilder::success_with_header(&msg, reply).build()
        }
        _ => return None,
    };
    frame.send(answer).await.ok()?;
    Some(())
}

pub(crate) async fn listen(
    cfg: &PocConfig,
    fs: MasterFilesystem,
    stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
    cfg.check().map_err(|_| invalid())?;
    // No fallible endpoint setup after installing namespace protection.
    let endpoint = bind(cfg).await?;
    let mount = fs.start_poc(cfg, LIFE).map_err(|_| invalid())?;
    serve(endpoint, Control::new(fs, mount, cfg.worker_id), stop);
    Ok(())
}

type Endpoint = (TcpListener, Arc<Vec<Key>>);

pub(crate) async fn listen_cluster(
    cfg: PocConfig,
    id: u64,
    fs: MasterFilesystem,
    stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
    cfg.check().map_err(|_| invalid())?;
    let t = cfg.topology.as_ref().ok_or_else(invalid)?;
    let addr = t
        .masters
        .iter()
        .find(|e| e.id == id)
        .ok_or_else(invalid)?
        .addr;
    let mut keys = vec![Key::scoped(
        &cfg.key_dir,
        Pair::ClientMaster,
        &t.cluster,
        0,
    )?];
    for w in &t.workers {
        keys.push(Key::scoped(
            &cfg.key_dir,
            Pair::WorkerMaster,
            &t.cluster,
            w.id,
        )?);
    }
    serve_state(
        (TcpListener::bind(addr).await?, Arc::new(keys)),
        ListenerState {
            pressure: Default::default(),
            tuning: Tuning::watch(&cfg),
            fs,
            cfg: Some(cfg),
            epoch: None,
            active: None,
            cursor: None,
            blocked: false,
        },
        stop,
    );
    rt::node("master", id);
    Ok(())
}

async fn bind(cfg: &PocConfig) -> io::Result<Endpoint> {
    let keys = Arc::new(vec![
        Key::load(&cfg.key_dir, Pair::ClientMaster)?,
        Key::load(&cfg.key_dir, Pair::WorkerMaster)?,
    ]);
    Ok((TcpListener::bind(cfg.master_addr).await?, keys))
}

#[cfg(all(test, feature = "read-through-worker-test"))]
pub(crate) async fn run(
    cfg: &PocConfig,
    state: Control,
    stop: oneshot::Receiver<()>,
) -> io::Result<()> {
    serve(bind(cfg).await?, state, stop);
    Ok(())
}

fn serve((listener, keys): Endpoint, state: Control, stop: oneshot::Receiver<()>) {
    serve_state(
        (listener, keys),
        ListenerState {
            pressure: Default::default(),
            tuning: Tuning::default(),
            fs: state.fs.clone(),
            cfg: None,
            epoch: None,
            active: Some(state),
            cursor: None,
            blocked: false,
        },
        stop,
    );
}
fn serve_state((listener, keys): Endpoint, state: ListenerState, mut stop: oneshot::Receiver<()>) {
    let tuning = state.tuning.clone();
    let tuned = state.cfg.as_ref().is_some_and(|c| c.tuning_file.is_some());
    if tuned {
        super::admission::monitor(
            tuning.clone(),
            &state.pressure,
            state.fs.master_monitor.clone(),
        );
    }
    let clients = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let state = Arc::new(Mutex::new(state));
    tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        let mut tick = tokio::time::interval(IDLE);

        loop {
            tokio::select! {
            biased;
            _=&mut stop=>break,
            _=tasks.join_next(),if !tasks.is_empty()=>{},
            _=tick.tick()=>{
            let copy=state.clone();
            let _=tokio::task::spawn_blocking(move||copy.lock().sweep()).await;
            },
            io=listener.accept(),if tasks.len()<tuning.get().master_connections=>{
            let Ok((sock,_))=io else{break};
            let (s,k)=(state.clone(),keys.clone());
            let clients=clients.clone();
            let cap=tuning.get().master_connections;
            let cap=if tuned { cap * 3 / 4 } else { cap };
            tasks.spawn(async move{let _=timeout(IDLE,handle(sock,k,s,clients,cap)).await;});
            }
            }
        }
    });
}
