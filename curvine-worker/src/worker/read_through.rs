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

//! Independent read service. No worker listener is registered by this module.
use curvine_config::read_through::ReadLoad;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub struct LoadMeter {
    sessions: AtomicUsize,
    bytes: AtomicUsize,
}

impl LoadMeter {
    pub fn snapshot(&self, full: bool) -> ReadLoad {
        ReadLoad {
            sessions: self.sessions.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            full,
        }
    }
}

use std::sync::Arc;
/// Outstanding reservations stay in the same counter across every resize.
/// A lower ceiling blocks new reservations but never revokes an old one.
#[derive(Default)]
struct Usage(Arc<AtomicUsize>);
struct Charge(Arc<AtomicUsize>, usize);
impl Usage {
    fn reserve(&self, amount: usize, limit: usize) -> Option<Charge> {
        self.0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(amount).filter(|total| *total <= limit)
            })
            .ok()?;
        Some(Charge(self.0.clone(), amount))
    }
    fn used(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Ordering::Relaxed);
    }
}

/// Foreground frames do not borrow transfer slots or fill bytes.
pub struct ReadBudget {
    sessions: Usage,
    bytes: Usage,
    max_sessions: usize,
    max_bytes: usize,
}
pub struct Permit {
    _session: Charge,
    _bytes: Charge,
}
impl ReadBudget {
    pub fn new(sessions: usize, bytes: usize) -> Option<Self> {
        if sessions == 0 || bytes == 0 || sessions.max(bytes) > tokio::sync::Semaphore::MAX_PERMITS
        {
            return None;
        }
        Some(Self {
            sessions: Usage::default(),
            bytes: Usage::default(),
            max_sessions: sessions,
            max_bytes: bytes,
        })
    }
    pub fn load(&self) -> ReadLoad {
        let sessions = self.sessions.used();
        let bytes = self.bytes.used();
        ReadLoad {
            sessions,
            bytes,
            full: sessions >= self.max_sessions || bytes >= self.max_bytes,
        }
    }
    pub fn try_enter(&self, size: u32) -> Option<Permit> {
        self.enter(size, self.max_sessions, self.max_bytes)
    }
    fn enter(&self, size: u32, sessions: usize, bytes: usize) -> Option<Permit> {
        if !(1..=curvine_proto::READ_THROUGH_MAX_FRAME).contains(&size) {
            return None;
        }
        Some(Permit {
            _session: self.sessions.reserve(1, sessions.min(self.max_sessions))?,
            _bytes: self
                .bytes
                .reserve(size as usize, bytes.min(self.max_bytes))?,
        })
    }
}

#[test]
fn read_through_shrink_does_not_recreate_capacity() {
    let b = ReadBudget::new(32, 128).unwrap();
    let a = b.enter(64, 2, 128).unwrap();
    let c = b.enter(64, 2, 128).unwrap();
    assert!(b.enter(1, 1, 32).is_none());
    drop(a);
    assert!(b.enter(1, 2, 32).is_none());
    assert_eq!(b.load().sessions, 1);
    drop(c);
    let d = b.enter(32, 1, 32).unwrap();
    assert!(b.enter(1, 1, 32).is_none());
    drop(d);
    assert_eq!(b.load().bytes, 0);
}

#[test]
fn read_through_admission_rolls_back_partial_reservations() {
    let b = ReadBudget::new(2, 8).unwrap();
    let first = b.try_enter(5).unwrap();
    assert!(b.try_enter(4).is_none());
    let last = b.try_enter(3).unwrap();
    assert!(b.load().full);
    drop(first);
    assert_eq!(b.load().bytes, 3);
    drop(last);
    assert_eq!(b.load().sessions, 0);
    assert!(b.try_enter(u32::MAX).is_none());
}

/// Construct once per configured endpoint, shared by all of its connections.
pub struct EndpointBudget {
    worker: Arc<ReadBudget>,
    endpoint: ReadBudget,
    #[cfg(feature = "read-through-poc")]
    tuning: Option<curvine_client_core::block::read_through_tuning::Tuning>,
}

impl EndpointBudget {
    pub fn new(worker: Arc<ReadBudget>, sessions: usize, bytes: usize) -> Option<Self> {
        Some(Self {
            worker,
            endpoint: ReadBudget::new(sessions, bytes)?,
            #[cfg(feature = "read-through-poc")]
            tuning: None,
        })
    }

    pub fn try_enter(&self, size: u32) -> Option<(Permit, Permit)> {
        #[cfg(feature = "read-through-poc")]
        if let Some(tuning) = &self.tuning {
            return tuning.with_limits(|c| {
                let enter = |b: &ReadBudget| b.enter(size, c.worker_reads, c.read_mib << 20);
                if c.pause_new {
                    return None;
                }
                Some((enter(&self.worker)?, enter(&self.endpoint)?))
            });
        }
        Some((self.worker.try_enter(size)?, self.endpoint.try_enter(size)?))
    }
}
#[test]
fn read_through_endpoints_share_a_worker_limit() {
    let w = Arc::new(ReadBudget::new(2, 12).unwrap());
    let a = EndpointBudget::new(w.clone(), 1, 8).unwrap();
    let b = EndpointBudget::new(w.clone(), 1, 8).unwrap();
    let first = a.try_enter(6).unwrap();
    assert!(a.try_enter(1).is_none());
    assert!(b.try_enter(7).is_none());
    let second = b.try_enter(6).unwrap();
    assert_eq!(w.load().sessions, 2);
    drop((first, second));
    assert_eq!(w.load().bytes, 0);
}
#[cfg(feature = "read-through-poc")]
pub mod cache_writer;
pub mod stream;

#[cfg(feature = "read-through-poc")]
mod coordinator;
#[cfg(feature = "read-through-poc")]
pub mod service;
