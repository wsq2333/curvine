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

//! Input from the authenticated dispatcher under the namespace read guard.
//! No RPC registration until trusted identities and invalidation are available.
use super::{Grants, Outcome, Request};
use crate::master::MasterMonitor;
use curvine_config::read_through::{EligibleMount, ReadObject, Route};
use curvine_proto::AcquireReadThroughResponse;
use std::time::Instant;

/// All values here come from the server, never from a decoded request.
/// The caller re-resolves the canonical name and ACL for both operations.
pub struct ReadView<'a> {
    pub serving_term: Option<u64>,
    pub generation: u64,
    pub mount: &'a EligibleMount,
    pub principal: Option<&'a str>,
    pub target: &'a str,
    pub version: &'a str,
    pub length: i64,
    pub cached: bool,
    pub worker: u32,
    pub session: &'a str,
}

pub fn serving_term(monitor: &MasterMonitor) -> Option<u64> {
    let term = monitor.term();
    (monitor.is_serving() && term == monitor.term()).then_some(term)
}

impl ReadView<'_> {
    fn resolve(&self, r: &Request) -> Result<ReadObject, Outcome> {
        let m = self.mount.info();
        let miss = &r.miss;
        if self.principal.is_none_or(str::is_empty)
            || r.path != self.target
            || m.mount_id != miss.mount_id
            || self.mount.fingerprint() != miss.fingerprint
        {
            return Err(Outcome::RtDenied);
        }
        if self.serving_term != Some(miss.term)
            || self.generation != miss.generation
            || miss.block_size != self.mount.block_size()
            || self.version.is_empty()
            || self.version != r.version
            || self.length != r.length
        {
            return Err(Outcome::RtStale);
        }
        if self.cached || self.mount.route(self.length, 0, true) != Route::Proxy {
            // These shortcuts skip ReadObject::resolve. Never redirect an
            // ambiguous name to another read path.
            self.mount
                .source_path(self.target)
                .ok_or(Outcome::RtDenied)?;
            return Err(if self.cached {
                Outcome::RtHit
            } else {
                Outcome::RtBypass
            });
        }
        ReadObject::resolve(
            self.mount,
            self.generation,
            self.target,
            self.length,
            self.version,
        )
        .ok_or(Outcome::RtDenied)
    }

    pub fn acquire(
        &self,
        book: &mut Grants,
        now: Instant,
        r: &Request,
    ) -> AcquireReadThroughResponse {
        let result = self
            .resolve(r)
            .and_then(|_| book.issue(now, self.principal.unwrap(), r, self.worker, self.session));
        match result {
            Ok(grant) => AcquireReadThroughResponse {
                outcome: Outcome::RtAccepted as i32,
                grant: Some(grant),
            },
            Err(reason) => AcquireReadThroughResponse {
                outcome: reason as i32,
                grant: None,
            },
        }
    }

    pub fn claim(
        &self,
        book: &mut Grants,
        now: Instant,
        ticket: &str,
    ) -> Result<ReadObject, Outcome> {
        let term = self.serving_term.ok_or(Outcome::RtStale)?;
        let req = book.claim(
            now,
            ticket,
            self.principal.ok_or(Outcome::RtDenied)?,
            self.worker,
            self.session,
            term,
        )?;
        self.resolve(&req).inspect_err(|_| book.finish(ticket))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_config::{read_through::ReadPolicy, MasterConf};
    use curvine_model::{MountInfo, Provider};
    use curvine_proto::ReadThroughMiss;
    use std::time::Duration;
    #[test]
    fn read_through_revalidates_authority_at_claim() {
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
                replicas: Some(1),
                auto_cache: true,
                block_size: Some(1 << 20),
                ..Default::default()
            },
            &MasterConf::default(),
        )
        .unwrap()
        .unwrap();
        let mut v = ReadView {
            serving_term: None,
            generation: 5,
            mount: &mount,
            principal: Some("a"),
            target: "/cache/item",
            version: "\"v1\"",
            length: 42,
            cached: false,
            worker: 1,
            session: "s",
        };
        let mut r = Request {
            request_id: 1,
            path: v.target.into(),
            version: "\"v1\"".into(),
            length: 42,
            miss: ReadThroughMiss {
                term: 7,
                generation: 5,
                mount_id: 0,
                fingerprint: mount.fingerprint().into(),
                block_size: 1 << 20,
            },
        };
        let mut b = Grants::new(4, Duration::from_secs(1)).unwrap();
        let now = Instant::now();
        assert_eq!(v.acquire(&mut b, now, &r).outcome(), Outcome::RtStale);
        v.serving_term = Some(7);
        r.path = "/cache/../item".into();
        assert_eq!(v.acquire(&mut b, now, &r).outcome(), Outcome::RtDenied);
        r.path = v.target.into();
        v.principal = None;
        assert_eq!(v.acquire(&mut b, now, &r).outcome(), Outcome::RtDenied);
        v.principal = Some("a");
        let t = v.acquire(&mut b, now, &r).grant.unwrap().ticket;
        v.session = "old";
        assert!(v.claim(&mut b, now, &t).is_err());
        v.session = "s";
        v.generation += 1;
        assert!(matches!(v.claim(&mut b, now, &t), Err(Outcome::RtStale)));
        // A failed revalidation of a consumed ticket releases its target immediately.
        r.request_id = 2;
        r.miss.generation = v.generation;
        let t = v.acquire(&mut b, now, &r).grant.unwrap().ticket;
        v.serving_term = Some(8);
        assert!(matches!(v.claim(&mut b, now, &t), Err(Outcome::RtStale)));
        b.finish(&t);
        r.miss.term = 8;
        r.request_id = 3;
        let t = v.acquire(&mut b, now, &r).grant.unwrap().ticket;
        let src = v.claim(&mut b, now, &t).unwrap();
        assert!(matches!(v.claim(&mut b, now, &t), Err(Outcome::RtStale)));
        assert_eq!(src.source(), "s3://bucket/root/item");
        assert_eq!(src.generation(), v.generation);
        assert_eq!(src.etag(), v.version);
        assert_eq!(src.length(), v.length);
        assert_eq!(src.target(), v.target);
    }
}

/// Placement prefilters health, capacity and session identity. Stale
/// observations never override the authoritative worker inventory.
pub struct Candidate<'a> {
    pub id: u32,
    pub session: &'a str,
    pub current_session: &'a str,
    pub received: Instant,
    pub writable: bool,
    pub available: u64,
    pub load: curvine_config::read_through::ReadLoad,
}

pub fn select<'a, 'b>(
    candidates: &'a [Candidate<'b>],
    now: Instant,
    max_age: std::time::Duration,
    size: u64,
) -> Option<&'a Candidate<'b>> {
    candidates
        .iter()
        .filter(|w| {
            w.writable
                && !w.load.full
                && w.available >= size
                && !w.session.is_empty()
                && w.session == w.current_session
                && now
                    .checked_duration_since(w.received)
                    .is_some_and(|age| age < max_age)
        })
        .min_by_key(|w| {
            (
                w.load.bytes,
                w.load.sessions,
                std::cmp::Reverse(w.available),
                w.id,
            )
        })
}

#[test]
fn read_through_filters_stale_and_saturated_nodes() {
    use std::time::Duration;
    let now = Instant::now();
    let make = |id| Candidate {
        id,
        session: "live",
        current_session: "live",
        received: now,
        writable: true,
        available: 100,
        load: Default::default(),
    };
    let mut set = [make(1), make(2), make(3), make(4)];
    set[0].session = "old";
    set[1].load.full = true;
    set[2].load.bytes = 32;
    let age = Duration::from_secs(2);
    assert_eq!(select(&set, now, age, 10).unwrap().id, 4);
    assert!(select(&set, now + age, age, 10).is_none());
    assert!(select(&set, now, age, 101).is_none());
}
