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

//! Registrations supplement ordinary heartbeats. Only a new grant advances the cursor.
use crate::master::fs::MasterFilesystem;
use curvine_config::read_through::{EligibleMount, Topology};
use curvine_model::{StorageType, WorkerAddress};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

pub(super) struct Registry {
    topology: Topology,
    sessions: BTreeMap<u32, (String, Instant)>,
    pub(super) cursor: u32,
}
impl Registry {
    pub(super) fn new(topology: Topology) -> Self {
        Self {
            topology,
            sessions: BTreeMap::new(),
            cursor: 0,
        }
    }
    pub(super) fn matches(&self, w: &WorkerAddress) -> bool {
        self.topology.workers.iter().any(|e| {
            e.id == w.worker_id
                && e.rpc.ip().to_string() == w.ip_addr
                && u32::from(e.rpc.port()) == w.rpc_port
        })
    }
    pub(super) fn refresh(&mut self, id: u32, session: &str, now: Instant) {
        self.sessions
            .insert(id, (session.into(), now + Duration::from_secs(15)));
    }
    pub(super) fn live(&self, id: u32, session: &str, now: Instant) -> bool {
        self.sessions
            .get(&id)
            .is_some_and(|(s, end)| s == session && now < *end)
    }
    pub(super) fn choose(
        &self,
        fs: &MasterFilesystem,
        m: &EligibleMount,
        now: Instant,
        busy: impl Fn(u32) -> bool,
    ) -> Option<(u32, String)> {
        let wm = fs.worker_manager.read();
        let policy = m.info().storage_type.unwrap_or(StorageType::Disk);
        self.sessions
            .iter()
            .filter(|(&id, (s, end))| {
                now < *end
                    && wm
                        .fill_candidate(id, s, policy, m.block_size())
                        .is_some_and(|w| self.matches(&w.address))
            })
            .min_by_key(|(id, _)| (busy(**id), **id <= self.cursor, **id))
            .map(|(&id, (session, _))| (id, session.clone()))
    }
}
#[test]
fn registration_deadline_and_replacement() {
    let now = Instant::now();
    let mut r = Registry::new(Topology {
        cluster: "test".into(),
        masters: vec![],
        workers: vec![],
    });
    r.refresh(1, "old", now);
    assert!(!r.live(1, "old", now + Duration::from_secs(15)));
    r.refresh(1, "new", now);
    assert!(!r.live(1, "old", now));
    assert!(r.live(1, "new", now));
}
