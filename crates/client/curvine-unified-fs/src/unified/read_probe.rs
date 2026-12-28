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

//! Process-local negative cache. A busy hint never grants permission.
use curvine_config::read_through::ReadObject;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

/// Process-local suppression scope only. No credentials or authorization.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ProbeKey {
    mount_id: u32,
    fingerprint: String,
    generation: u64,
    target: String,
    etag: String,
    principal_id: String,
}

impl ProbeKey {
    pub(crate) fn new(object: &ReadObject, principal_id: &str) -> Option<Self> {
        if principal_id.trim().is_empty() {
            return None;
        }
        Some(Self {
            mount_id: object.mount_id(),
            fingerprint: object.fingerprint().to_owned(),
            generation: object.generation(),
            target: object.target().to_owned(),
            etag: object.etag().to_owned(),
            principal_id: principal_id.to_owned(),
        })
    }
}

pub struct ProbeGate {
    entries: Mutex<HashMap<ProbeKey, Option<Instant>>>,
    max: usize,
}
pub struct Probe {
    gate: Arc<ProbeGate>,
    key: ProbeKey,
    retry: Option<Instant>,
}
impl ProbeGate {
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::default(),
            max,
        })
    }
    pub fn try_start(self: &Arc<Self>, key: ProbeKey, now: Instant) -> Option<Probe> {
        // Contending for the map is not evidence that this key is busy.
        // No I/O or await inside this short, capacity-bounded section.
        let mut entries = self.entries.lock().ok()?;
        if entries.len() >= self.max {
            entries.retain(|_, at| at.is_none_or(|deadline| deadline > now));
        }
        if entries.len() >= self.max
            || entries
                .get(&key)
                .is_some_and(|v| v.is_none_or(|deadline| deadline > now))
        {
            return None;
        }
        entries.insert(key.clone(), None);
        Some(Probe {
            gate: self.clone(),
            key,
            retry: None,
        })
    }
}
impl Probe {
    pub fn busy(mut self, now: Instant, delay: Duration) {
        self.retry = Some(now + delay.min(Duration::from_secs(1)));
    }
}
impl Drop for Probe {
    fn drop(&mut self) {
        if let Ok(mut entries) = self.gate.entries.lock() {
            if self.retry.is_some() {
                if let Some(entry) = entries.get_mut(&self.key) {
                    *entry = self.retry;
                }
            } else {
                entries.remove(&self.key);
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> ProbeKey {
        ProbeKey {
            mount_id: 1,
            fingerprint: "mount".into(),
            generation: 1,
            target: "/cache/a".into(),
            etag: "v1".into(),
            principal_id: "alice".into(),
        }
    }

    #[test]
    fn read_through_busy_is_bounded_and_cancel_safe() {
        let gate = ProbeGate::new(1);
        let now = Instant::now();
        let a = gate.try_start(key(), now).unwrap();
        let other = ProbeKey {
            principal_id: "bob".into(),
            ..key()
        };
        assert!(gate.try_start(other.clone(), now).is_none());
        a.busy(now, Duration::MAX);
        assert!(gate.try_start(key(), now).is_none());
        let later = now + Duration::from_secs(1);
        drop(gate.try_start(other, later).unwrap());
        assert!(gate.try_start(key(), later).is_some());
    }

    #[test]
    fn read_through_inflight_and_busy_are_scoped() {
        let gate = ProbeGate::new(7);
        let now = Instant::now();
        let old = gate.try_start(key(), now).unwrap();
        let variants = [
            ProbeKey {
                etag: "v2".into(),
                ..key()
            },
            ProbeKey {
                mount_id: 2,
                ..key()
            },
            ProbeKey {
                fingerprint: "other".into(),
                ..key()
            },
            ProbeKey {
                generation: 2,
                ..key()
            },
            ProbeKey {
                target: "/cache/b".into(),
                ..key()
            },
            ProbeKey {
                principal_id: "bob".into(),
                ..key()
            },
        ];
        let enter_others = || {
            variants
                .iter()
                .map(|k| gate.try_start(k.clone(), now).unwrap())
                .collect::<Vec<_>>()
        };
        assert!(gate.try_start(key(), now).is_none());
        drop(enter_others());
        old.busy(now, Duration::from_millis(20));
        let others = enter_others();
        assert!(gate
            .try_start(key(), now + Duration::from_millis(19))
            .is_none());
        let after = now + Duration::from_millis(20);
        let renewed = gate.try_start(key(), after).unwrap();
        drop(others);
        assert!(gate.try_start(key(), after).is_none());
        drop(renewed);
        assert!(gate.try_start(key(), after).is_some());
    }

    #[test]
    fn read_through_concurrent_same_scope_admits_once() {
        let gate = ProbeGate::new(8);
        let start = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            let attempts: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        gate.try_start(key(), Instant::now())
                    })
                })
                .collect();
            // Hold every result until all contenders have returned.
            let held: Vec<_> = attempts
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect();
            assert_eq!(held.len(), 1);
        });
    }
}
