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

//! Shared file watcher for private server endpoints. Never watch a resolved
//! inode: projected volumes replace the directory symlink on update.
use super::read_through_metrics as rt;
use curvine_config::{read_through::PocConfig, read_through_tuning::Limits};
use std::{
    io::Read,
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};

#[derive(Default, Clone)]
pub struct Tuning(Arc<RwLock<Snapshot>>);

#[derive(Default)]
struct Snapshot {
    limits: Arc<Limits>,
    document: String,
}

impl Tuning {
    pub fn get(&self) -> Arc<Limits> {
        Arc::clone(&self.0.read().unwrap().limits)
    }

    /// Serialize short, synchronous resource reservations with a resize.
    pub fn with_limits<T>(&self, reserve: impl FnOnce(&Limits) -> T) -> T {
        reserve(&self.0.read().unwrap().limits)
    }

    pub fn watch(cfg: &PocConfig) -> Self {
        let (Some(path), Some(t)) = (cfg.tuning_file.clone(), cfg.topology.as_ref()) else {
            return Self::default();
        };
        let cluster = t.cluster.clone();
        let mount = cfg.mount_id;
        let current = Self(Arc::new(RwLock::new(Snapshot {
            limits: Arc::new(Limits {
                pause_new: true,
                ..Default::default()
            }),
            document: String::new(),
        })));
        let weak = Arc::downgrade(&current.0);
        tokio::spawn(async move {
            let mut error = None;
            while let Some(handle) = weak.upgrade() {
                let file = path.clone();
                let scope = cluster.clone();
                let result =
                    tokio::task::spawn_blocking(move || Self(handle).reload(&file, &scope, mount))
                        .await
                        .unwrap_or(Err("watcher failure"));
                if let Err(reason) = result {
                    rt::event("config_rejected");
                    if error != Some(reason) {
                        log::warn!("read-through tuning rejected: {reason}");
                    }
                }
                error = result.err();
                rt::gauge("config_error", error.is_some() as usize);
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
        current
    }

    fn reload(&self, path: &Path, cluster: &str, mount: u32) -> Result<(), &'static str> {
        let mut input = String::new();
        std::fs::File::open(path)
            .map_err(|_| "missing file")?
            .take(16385)
            .read_to_string(&mut input)
            .map_err(|_| "read failed")?;
        if input.len() > 16384 {
            return Err("oversized document");
        }
        let next = Limits::parse(&input, cluster, mount)?;
        let mut old = self.0.write().unwrap();
        if input == old.document {
            return Ok(());
        }
        if next.revision <= old.limits.revision {
            return Err("non-increasing revision");
        }
        let revision = next.revision;
        // Non-secret change detector for the rollout tool, never used as authorization.
        let checksum = input
            .bytes()
            .fold(2166136261u32, |h, b| (h ^ b as u32).wrapping_mul(16777619));
        *old = Snapshot {
            limits: Arc::new(next),
            document: input,
        };
        old.limits.visit(rt::gauge);
        rt::gauge("config_checksum", checksum as usize);
        rt::gauge("revision", revision as usize);
        log::info!("read-through tuning accepted revision={revision}");
        Ok(())
    }
}
