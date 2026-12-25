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
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub struct ProbeGate {
    entries: Mutex<HashMap<String, Option<Instant>>>,
    max: usize,
}
pub struct Probe {
    gate: Arc<ProbeGate>,
    key: String,
    retry: Option<Instant>,
}
impl ProbeGate {
    pub fn new(max: usize) -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::default(),
            max,
        })
    }
    /// Key includes the canonical target, mount generation and principal.
    pub fn try_start(self: &Arc<Self>, key: String, now: Instant) -> Option<Probe> {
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
                entries.insert(std::mem::take(&mut self.key), self.retry);
            } else {
                entries.remove(&self.key);
            }
        }
    }
}
#[test]
fn read_through_busy_is_bounded_and_cancel_safe() {
    let gate = ProbeGate::new(1);
    let now = Instant::now();
    let a = gate.try_start("a".into(), now).unwrap();
    assert!(gate.try_start("a".into(), now).is_none());
    a.busy(now, Duration::MAX);
    assert!(gate.try_start("a".into(), now).is_none());
    let later = now + Duration::from_secs(1);
    drop(gate.try_start("b".into(), later).unwrap());
    assert!(gate.try_start("a".into(), later).is_some());
}
