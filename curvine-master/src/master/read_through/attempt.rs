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

//! Per-worker attempts with mount-wide target and replay fences. All mutations are serialized by the namespace write guard.
use super::{authority::ReadView, Grants, Outcome, Request, Utils};
use curvine_config::read_through::ReadObject;
use lru::LruCache;
use std::{
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Epoch {
    pub term: u64,
    pub leadership: u64,
    pub restore: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Phase {
    Claimed,
    Writing,
    Sealed,
    Publishing,
    Confirmed,
    Aborted,
    Unknown,
}

/// Capability owned by the write task. Never serialize the ticket or log it.
pub struct Attempt {
    pub(crate) slot: (u32, usize),
    pub(crate) id: String,
    pub(crate) object: ReadObject,
    pub(crate) parent: i64,
    pub(crate) worker: u32,
    pub(crate) session: String,
    pub(crate) principal: String,
    ticket: String,
    epoch: Epoch,
    lease: Arc<()>,
}

impl Attempt {
    pub(crate) fn writer(&self) -> Weak<()> {
        Arc::downgrade(&self.lease)
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn object(&self) -> &ReadObject {
        &self.object
    }
    pub fn parent(&self) -> i64 {
        self.parent
    }
    pub fn worker(&self) -> u32 {
        self.worker
    }
}

struct Owner {
    path: String,
    ticket: String,
    lease: Weak<()>,
    phase: Phase,
}

/// A short-lived, mount-wide fence. No unbounded map of missing paths.
pub struct Attempts {
    pub(crate) epoch: Epoch,
    generation: u64,
    book: Grants,
    // A slot is only a bounded storage index. The ticket, attempt ID,
    // epoch, session and capability are still the authority.
    owners: std::collections::HashMap<(u32, usize), Owner>,
    per_worker: usize,
    parallel_mode: bool,
    replay_limit: usize,
    replay: LruCache<(String, u64), Instant>,
}

impl Attempts {
    pub fn new(epoch: Epoch, generation: u64, capacity: usize, ttl: Duration) -> Option<Self> {
        Some(Self {
            epoch,
            generation,
            book: Grants::new(1, ttl)?,
            replay_limit: std::num::NonZeroUsize::new(capacity)?.get(),
            // Insert on issue, never on completion: even out-of-order exits
            // preserve FIFO expiry without evicting a live key.
            replay: LruCache::unbounded(),
            owners: Default::default(),
            per_worker: 1,
            parallel_mode: false,
        })
    }
    pub(crate) fn set_limit(&mut self, workers: usize, tunable: bool) {
        self.book.capacity = workers.clamp(1, 4);
        // Fix recovery policy at activation, even for a single tunable Worker.
        self.parallel_mode = workers > 1 || tunable;
    }

    pub(crate) fn parallel(&self) -> bool {
        self.parallel_mode
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn invalidate(&mut self) {
        self.generation = self.generation.saturating_add(1);
        for owner in self.owners.values_mut() {
            owner.phase = Phase::Aborted;
        }
        // Keep replay records until their original expiry.
        self.book.finish_trial();
    }

    fn validate(&self, v: &ReadView<'_>) -> Result<(), Outcome> {
        if self.generation == u64::MAX
            || v.generation != self.generation
            || v.serving_term != Some(self.epoch.term)
        {
            return Err(Outcome::RtStale);
        }
        if v.principal.is_none_or(|p| p.trim().is_empty()) || v.session.is_empty() {
            return Err(Outcome::RtDenied);
        }
        Ok(())
    }

    pub(crate) fn tune(&mut self, limits: &curvine_config::read_through_tuning::Limits) {
        self.book.capacity = limits.global_writers;
        self.per_worker = limits.worker_writers;
        self.replay_limit = limits.fill_replays;
    }
    fn reap(&mut self, now: Instant) {
        for _ in 0..256 {
            if self.replay.peek_lru().is_none_or(|(_, until)| *until > now) {
                break;
            }
            self.replay.pop_lru();
        }
        self.owners.retain(|_, o| {
            if o.lease.strong_count() == 0 {
                self.book.finish(&o.ticket);
                return false;
            }
            true
        });
        self.book.reap_trial(now);
    }

    fn busy(&self, v: &ReadView<'_>) -> bool {
        self.owners.len() >= self.book.capacity
            || self.owners.keys().filter(|(w, _)| *w == v.worker).count() >= self.per_worker
            || self.owners.values().any(|o| o.path == v.target)
    }

    pub(crate) fn acquire(
        &mut self,
        now: Instant,
        v: &ReadView<'_>,
        r: &Request,
        parent: i64,
    ) -> Result<Attempt, Outcome> {
        let grant = self.issue(now, v, r)?;
        self.claim(now, v, &grant.ticket, parent).inspect_err(|_| {
            self.book.finish(&grant.ticket);
            self.reap(now);
        })
    }

    pub fn issue(
        &mut self,
        now: Instant,
        v: &ReadView<'_>,
        r: &Request,
    ) -> Result<super::Grant, Outcome> {
        self.validate(v)?;
        self.reap(now);
        if self.busy(v) {
            return Err(Outcome::RtBusy);
        }
        let key = (
            v.principal.ok_or(Outcome::RtDenied)?.to_owned(),
            r.request_id,
        );
        if self.replay.contains(&key) {
            return Err(Outcome::RtStale);
        }
        if self.replay.len() >= self.replay_limit {
            return Err(Outcome::RtBusy);
        }
        let reply = v.acquire(&mut self.book, now, r);
        let why = reply.outcome();
        let grant = reply.grant.ok_or(why)?;
        self.replay.put(key, now + self.book.ttl);
        Ok(grant)
    }

    pub fn claim(
        &mut self,
        now: Instant,
        v: &ReadView<'_>,
        ticket: &str,
        parent: i64,
    ) -> Result<Attempt, Outcome> {
        self.validate(v)?;
        if self.busy(v) {
            return Err(Outcome::RtBusy);
        }
        let slot = (0..self.per_worker)
            .map(|i| (v.worker, i))
            .find(|key| !self.owners.contains_key(key))
            .ok_or(Outcome::RtBusy)?;
        let object = v.claim(&mut self.book, now, ticket)?;
        let lease = Arc::new(());
        self.owners.insert(
            slot,
            Owner {
                path: v.target.to_owned(),
                ticket: ticket.into(),
                lease: Arc::downgrade(&lease),
                phase: Phase::Claimed,
            },
        );
        Ok(Attempt {
            slot,
            id: Utils::uuid(),
            object,
            parent,
            worker: v.worker,
            session: v.session.into(),
            principal: v.principal.unwrap().into(),
            ticket: ticket.into(),
            epoch: self.epoch,
            lease,
        })
    }

    fn owns(&self, a: &Attempt) -> bool {
        self.owners.get(&a.slot).is_some_and(|o| {
            a.slot.0 == a.worker
                && o.path == a.object.target()
                && o.lease.ptr_eq(&Arc::downgrade(&a.lease))
                && o.ticket == a.ticket
        })
    }

    #[cfg(test)]
    pub(crate) fn expire_internal_grant(&mut self) {
        self.book.expire(Instant::now() + self.book.ttl);
    }

    pub(crate) fn awaiting_publication(&self) -> bool {
        self.owners
            .values()
            .any(|o| o.phase == Phase::Publishing && o.lease.strong_count() != 0)
    }

    pub fn live_writer(&self) -> bool {
        self.owners.values().any(|o| o.lease.strong_count() != 0)
    }

    pub fn phase(&mut self, now: Instant, epoch: Epoch, a: &Attempt) -> Result<Phase, Outcome> {
        if epoch == self.epoch
            && a.epoch == epoch
            && self.owns(a)
            && a.object.generation() == self.generation
        {
            // The first rename is already fenced. Expiry cannot undo that
            // intent or prevent checking its exact journal acknowledgement.
            if let Some(phase @ (Phase::Publishing | Phase::Confirmed)) =
                self.owners.get(&a.slot).map(|o| o.phase)
            {
                return Ok(phase);
            }
        }
        self.book.expire(now);
        let e = self.book.entries.get(&a.ticket).ok_or(Outcome::RtStale)?;
        if epoch != self.epoch
            || a.epoch != epoch
            || !self.owns(a)
            || a.object.generation() != self.generation
            || e.finished
            || !e.claimed
            || e.principal != a.principal
            || e.grant.session != a.session
            || e.grant.worker != a.worker
        {
            return Err(Outcome::RtStale);
        }
        Ok(self.owners.get(&a.slot).unwrap().phase)
    }

    pub fn advance(
        &mut self,
        now: Instant,
        epoch: Epoch,
        a: &Attempt,
        next: Phase,
    ) -> Result<(), Outcome> {
        use Phase::*;
        let phase = self.phase(now, epoch, a)?;
        if !matches!(
            (phase, next),
            (Claimed, Writing)
                | (Writing, Sealed)
                | (Sealed, Publishing)
                | (Publishing, Confirmed | Unknown)
        ) {
            return Err(Outcome::RtStale);
        }
        self.owners.get_mut(&a.slot).unwrap().phase = next;
        if matches!(next, Confirmed | Unknown) {
            self.book.finish(&a.ticket)
        }
        Ok(())
    }

    pub fn abort(&mut self, a: &Attempt) -> bool {
        if !self.owns(a) {
            return false;
        }
        let o = self.owners.get_mut(&a.slot).unwrap();
        if !matches!(o.phase, Phase::Claimed | Phase::Writing | Phase::Sealed) {
            return false;
        }
        o.phase = Phase::Aborted;
        self.book.finish(&a.ticket);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_config::{read_through::ReadPolicy, MasterConf};
    use curvine_model::{MountInfo, Provider};
    use curvine_proto::ReadThroughMiss;
    #[test]
    fn read_through_attempt_fences_replay_expiry_and_recovery() {
        let mount = ReadPolicy {
            enabled: true,
            immutable: true,
            direct_ufs: true,
        }
        .validate(
            &MountInfo {
                cv_path: "/cache".into(),
                ufs_path: "s3://bucket/root".into(),
                provider: Some(Provider::Opendal),
                block_size: Some(1 << 20),
                replicas: Some(1),
                auto_cache: true,
                ..Default::default()
            },
            &MasterConf::default(),
        )
        .unwrap()
        .unwrap();
        let epoch = Epoch {
            term: 2,
            leadership: 1,
            restore: 0,
        };
        let now = Instant::now();
        let ttl = Duration::from_secs(1);
        let mut a = Attempts::new(epoch, 5, 4, ttl).unwrap();
        let mut v = ReadView {
            serving_term: Some(2),
            generation: 5,
            mount: &mount,
            principal: Some("a"),
            target: "/cache/file",
            version: "\"v1\"",
            length: 2,
            cached: false,
            worker: 1,
            session: "s",
        };
        let mut r = Request {
            request_id: 1,
            path: v.target.into(),
            length: 2,
            version: v.version.into(),
            miss: ReadThroughMiss {
                term: 2,
                generation: 5,
                mount_id: 0,
                fingerprint: mount.fingerprint().into(),
                block_size: 1 << 20,
            },
        };
        let g = a.issue(now, &v, &r).unwrap();
        v.principal = Some("b");
        assert!(a.claim(now, &v, &g.ticket, 1).is_err());
        v.principal = Some("a");
        v.session = "other";
        assert!(a.claim(now, &v, &g.ticket, 1).is_err());
        v.session = "s";
        let owner = a.claim(now, &v, &g.ticket, 1).unwrap();
        assert!(a.claim(now, &v, &g.ticket, 1).is_err());
        for changed in [
            Epoch { term: 3, ..epoch },
            Epoch {
                leadership: 3,
                ..epoch
            },
            Epoch {
                restore: 1,
                ..epoch
            },
        ] {
            assert!(a.phase(now, changed, &owner).is_err());
        }
        assert!(a.advance(now, epoch, &owner, Phase::Publishing).is_err());
        a.advance(now, epoch, &owner, Phase::Writing).unwrap();
        assert!(a.phase(now + ttl, epoch, &owner).is_err());
        a.invalidate();
        assert!(a.issue(now + ttl, &v, &r).is_err());
        r.request_id += 1;
        r.miss.generation += 1;
        v.generation += 1;
        assert_eq!(a.issue(now + ttl, &v, &r).err(), Some(Outcome::RtBusy));
        assert!(a.book.paths.is_empty());
        drop(owner);
        let g = a.issue(now + ttl, &v, &r).unwrap();
        let b = a.claim(now + ttl, &v, &g.ticket, 1).unwrap();
        a.book.finish("obsolete");
        assert_eq!(a.phase(now + ttl, epoch, &b), Ok(Phase::Claimed));
        assert!(a.abort(&b));
        assert!(!a.abort(&b));
    }
}
