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
    ttl: Duration,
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
            entries: HashMap::new(),
            paths: HashMap::new(),
            requests: HashMap::new(),
            expiry: VecDeque::new(),
        })
    }

    fn expire(&mut self, now: Instant) {
        while self.expiry.front().is_some_and(|(at, _)| *at <= now) {
            let (_, ticket) = self.expiry.pop_front().unwrap();
            self.finish(&ticket);
            if let Some(e) = self.entries.remove(&ticket) {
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
        debug_assert_eq!(self.capacity, 1);
        if let Some((_, ticket)) = self.expiry.front().cloned() {
            self.finish(&ticket);
        }
    }

    // Only the isolated single-writer trial compresses retired grants.
    // Multi-ticket callers retain the original entries through expiry.
    #[cfg(feature = "read-through-poc")]
    fn take_finished_trial(&mut self, now: Instant) -> Option<((String, u64), Instant)> {
        debug_assert_eq!(self.capacity, 1);
        self.expire(now);
        let (_, ticket) = self.expiry.front()?;
        if !self.entries.get(ticket)?.finished {
            return None;
        }
        let (until, ticket) = self.expiry.pop_front()?;
        let entry = self.entries.remove(&ticket)?;
        let key = (entry.principal, entry.request.request_id);
        self.requests.remove(&key);
        // finish() already released the path, which may have a successor.
        Some((key, until))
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
            if e.request != *req || e.finished {
                return Err(Outcome::RtStale);
            }
            return Ok(e.grant.clone());
        }
        if self.paths.contains_key(&req.path) || self.entries.len() >= self.capacity {
            return Err(Outcome::RtBusy);
        }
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
        if e.finished || e.claimed || term != e.grant.term {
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
pub(crate) mod service;

#[cfg(feature = "read-through-poc")]
mod registry;
