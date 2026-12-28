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
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Separate foreground budget, never borrows transfer execution slots.
/// The byte budget covers outstanding frames, not whole objects.
pub struct ReadBudget {
    sessions: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    load: Arc<LoadMeter>,
}
pub struct Permit {
    _session: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    size: usize,
    load: Arc<LoadMeter>,
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.load.bytes.fetch_sub(self.size, Ordering::Relaxed);
        self.load.sessions.fetch_sub(1, Ordering::Relaxed);
    }
}
impl ReadBudget {
    pub fn new(sessions: usize, bytes: usize) -> Option<Self> {
        if sessions == 0 || bytes == 0 || sessions.max(bytes) > Semaphore::MAX_PERMITS {
            return None;
        }
        Some(Self {
            sessions: Arc::new(Semaphore::new(sessions)),
            bytes: Arc::new(Semaphore::new(bytes)),
            load: Arc::default(),
        })
    }
    pub fn load(&self) -> ReadLoad {
        self.load
            .snapshot(self.sessions.available_permits() == 0 || self.bytes.available_permits() == 0)
    }
    pub fn try_enter(&self, size: u32) -> Option<Permit> {
        if !(1..=curvine_proto::READ_THROUGH_MAX_FRAME).contains(&size) {
            return None;
        }
        let session = self.sessions.clone().try_acquire_owned().ok()?;
        let bytes = self.bytes.clone().try_acquire_many_owned(size).ok()?;
        self.load.sessions.fetch_add(1, Ordering::Relaxed);
        self.load.bytes.fetch_add(size as usize, Ordering::Relaxed);
        Some(Permit {
            _session: session,
            _bytes: bytes,
            size: size as usize,
            load: self.load.clone(),
        })
    }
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
}

impl EndpointBudget {
    pub fn new(worker: Arc<ReadBudget>, sessions: usize, bytes: usize) -> Option<Self> {
        Some(Self {
            worker,
            endpoint: ReadBudget::new(sessions, bytes)?,
        })
    }

    pub fn try_enter(&self, size: u32) -> Option<(Permit, Permit)> {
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
