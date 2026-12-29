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

//! Volatile read-only grants. The owner serializes calls and supplies monotonic time.
#[cfg(feature = "read-through-poc")]
pub mod attempt;
pub mod authority;
use curvine_proto::{
    AcquireReadThroughRequest as Request, ReadThroughGrant as Grant, ReadThroughOutcome as Outcome,
};
use curvine_runtime::common::Utils;
use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

struct Entry {
    until: Instant,
    charge: usize,
    request: Request,
    principal: String,
    grant: Grant,
    claimed: bool,
    finished: bool,
}

/// Replay records live until the original deadline, including after Close.
/// Earlier attempts cannot release a successor for the same target.
pub struct Grants {
    capacity: usize,
    // Entries stay in issuance order for the full replay window. The use
    // deadline is independent and may become shorter on later grants.
    ttl: Duration,
    use_ttl: Duration,
    byte_limit: usize,
    charged: usize,
    entries: HashMap<String, Entry>,
    paths: HashMap<String, String>,
    requests: HashMap<(String, u64), String>,
    expiry: VecDeque<(Instant, String)>,
}

impl Grants {
    pub fn new(capacity: usize, ttl: Duration) -> Option<Self> {
        if capacity == 0 || ttl.is_zero() || ttl > Duration::from_secs(300) {
            return None;
        }
        Some(Self {
            capacity,
            ttl,
            use_ttl: ttl,
            byte_limit: usize::MAX,
            charged: 0,
            entries: HashMap::new(),
            paths: HashMap::new(),
            requests: HashMap::new(),
            expiry: VecDeque::new(),
        })
    }

    fn expire(&mut self, now: Instant) {
        for _ in 0..256 {
            if self.expiry.front().is_none_or(|(at, _)| *at > now) {
                break;
            }
            let (_, ticket) = self.expiry.pop_front().unwrap();
            self.finish(&ticket);
            if let Some(e) = self.entries.remove(&ticket) {
                self.charged -= e.charge;
                self.requests.remove(&(e.principal, e.request.request_id));
            }
        }
    }

    pub fn finish(&mut self, ticket: &str) {
        if let Some(e) = self.entries.get_mut(ticket) {
            e.finished = true;
            if self.paths.get(&e.request.path).is_some_and(|v| v == ticket) {
                self.paths.remove(&e.request.path);
            }
        }
    }

    #[cfg(feature = "read-through-poc")]
    fn finish_trial(&mut self) {
        for (_, ticket) in self.expiry.clone() {
            self.finish(&ticket);
        }
    }

    // Attempts keeps its own mount-wide replay keys in issue order.
    #[cfg(feature = "read-through-poc")]
    fn reap_trial(&mut self, now: Instant) {
        self.expire(now);
        self.expiry.retain(|(_, ticket)| {
            if self.entries.get(ticket).is_some_and(|e| e.finished) {
                let e = self.entries.remove(ticket).unwrap();
                self.charged -= e.charge;
                self.requests.remove(&(e.principal, e.request.request_id));
                return false;
            }
            true
        });
    }

    pub fn issue(
        &mut self,
        now: Instant,
        principal: &str,
        req: &Request,
        worker: u32,
        session: &str,
    ) -> Result<Grant, Outcome> {
        self.expire(now);
        if principal.is_empty() || session.is_empty() || req.request_id == 0 {
            return Err(Outcome::RtDenied);
        }
        let key = (principal.to_owned(), req.request_id);
        if let Some(ticket) = self.requests.get(&key) {
            let e = &self.entries[ticket];
            if e.request != *req || e.finished || now >= e.until {
                return Err(Outcome::RtStale);
            }
            return Ok(e.grant.clone());
        }
        // Include all cloned keys, heap-backed request fields and index overhead.
        let charge = 1536
            + 2 * (principal.len() + req.path.len())
            + req.version.len()
            + req.miss.fingerprint.len()
            + session.len();
        if let Some(ticket) = self.paths.get(&req.path) {
            if self.entries[ticket].until <= now {
                self.finish(&ticket.clone());
            }
        }
        if self.paths.contains_key(&req.path)
            || self.entries.len() >= self.capacity
            || charge > self.byte_limit.saturating_sub(self.charged)
        {
            return Err(Outcome::RtBusy);
        }
        self.charged += charge;
        let ticket = Utils::uuid();
        let grant = Grant {
            ticket: ticket.clone(),
            worker,
            session: session.into(),
            term: req.miss.term,
        };
        self.requests.insert(key, ticket.clone());
        self.paths.insert(req.path.clone(), ticket.clone());
        self.expiry.push_back((now + self.ttl, ticket.clone()));
        self.entries.insert(
            ticket,
            Entry {
                until: now + self.use_ttl,
                charge,
                request: req.clone(),
                principal: principal.into(),
                grant: grant.clone(),
                claimed: false,
                finished: false,
            },
        );
        Ok(grant)
    }

    pub fn claim(
        &mut self,
        now: Instant,
        ticket: &str,
        principal: &str,
        worker: u32,
        session: &str,
        term: u64,
    ) -> Result<Request, Outcome> {
        self.expire(now);
        let e = self.entries.get_mut(ticket).ok_or(Outcome::RtStale)?;
        if e.principal != principal || e.grant.worker != worker || e.grant.session != session {
            return Err(Outcome::RtDenied);
        }
        if now >= e.until || e.finished || e.claimed || term != e.grant.term {
            return Err(Outcome::RtStale);
        }
        e.claimed = true;
        Ok(e.request.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn read_through_resize_preserves_replay_and_deadlines() {
        let start = Instant::now();
        let mut g = Grants::new(8192, Duration::from_secs(30)).unwrap();
        let mut r = Request {
            path: "/a".into(),
            request_id: 1,
            ..Default::default()
        };
        let a = g.issue(start, "c", &r, 1, "s").unwrap();
        g.use_ttl = Duration::from_secs(5);
        r.request_id = 2;
        r.path = "/b".into();
        let b = g.issue(start, "c", &r, 1, "s").unwrap();
        let later = start + Duration::from_secs(6);
        assert!(g.claim(later, &b.ticket, "c", 1, "s", 0).is_err());
        assert!(g.claim(later, &a.ticket, "c", 1, "s", 0).is_ok());
        assert_eq!(g.issue(later, "c", &r, 1, "s"), Err(Outcome::RtStale));
        for i in 3..5000 {
            r.request_id = i;
            r.path = format!("/{i}");
            let t = g.issue(later, "c", &r, 1, "s").unwrap();
            g.finish(&t.ticket);
        }
        r.request_id = 5001;
        g.capacity = 1;
        assert_eq!(g.issue(later, "c", &r, 1, "s"), Err(Outcome::RtBusy));
        g.capacity = 8192;
        g.byte_limit = 1;
        assert_eq!(g.issue(later, "c", &r, 1, "s"), Err(Outcome::RtBusy));
        let end = later + Duration::from_secs(31);
        g.expire(end);
        assert_eq!(g.entries.len(), 4999 - 256);
        for _ in 0..20 {
            g.expire(end);
        }
        assert_eq!(g.charged, 0);
        assert!(g.requests.is_empty() && g.paths.is_empty());
    }
    #[test]
    fn read_through_replay_limit_and_stale_close() {
        let start = Instant::now();
        let ttl = Duration::from_secs(1);
        let mut book = Grants::new(2, ttl).unwrap();
        let mut req = Request {
            request_id: 1,
            path: "/a".into(),
            ..Default::default()
        };
        let a = book.issue(start, "client", &req, 1, "s").unwrap();
        assert_eq!(book.issue(start, "client", &req, 1, "s").unwrap(), a);
        req.request_id = 2;
        assert_eq!(
            book.issue(start, "client", &req, 1, "s"),
            Err(Outcome::RtBusy)
        );
        assert!(book.claim(start, &a.ticket, "client", 1, "old", 0).is_err());
        book.claim(start, &a.ticket, "client", 1, "s", 0).unwrap();
        assert!(book.claim(start, &a.ticket, "client", 1, "s", 0).is_err());
        book.finish(&a.ticket);
        let b = book.issue(start, "client", &req, 1, "s").unwrap();
        book.finish(&a.ticket);
        assert_eq!(book.paths["/a"], b.ticket);
        req.path = "/b".into();
        req.request_id = 3;
        assert_eq!(
            book.issue(start, "client", &req, 1, "s"),
            Err(Outcome::RtBusy)
        );
        assert!(book
            .claim(start + ttl, &b.ticket, "client", 1, "s", 0)
            .is_err());
        assert!(book.issue(start + ttl, "client", &req, 1, "s").is_ok());
    }
}

#[cfg(feature = "read-through-poc")]
pub(crate) mod admission;
#[cfg(feature = "read-through-poc")]
pub(crate) mod service;

#[cfg(feature = "read-through-poc")]
mod registry;
