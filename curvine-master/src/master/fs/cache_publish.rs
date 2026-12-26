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

//! Internal, opt-in single-mount experiment. No public RPC dispatch.
use super::*;
use crate::master::read_through::{
    attempt::{Attempt, Attempts, Epoch, Phase},
    authority::ReadView,
};
use curvine_config::read_through::EligibleMount;
use curvine_proto::AcquireReadThroughRequest;
use std::time::Instant;

pub(crate) struct Trial {
    mount: EligibleMount,
    attempts: Attempts,
}

fn below(root: &str, path: &str) -> bool {
    path == root
        || path
            .strip_prefix(root.trim_end_matches('/'))
            .is_some_and(|rest| rest.starts_with('/'))
}

impl FsDir {
    pub(crate) fn invalidate_fill(&mut self, path: &str) {
        if let Some(t) = self.fills.as_mut() {
            let root = &t.mount.info().cv_path;
            if below(root, path) || below(path, root) {
                t.attempts.invalidate()
            }
        }
    }
    pub(crate) fn invalidate_mount(&mut self, id: u32, path: Option<&str>) {
        if let Some(t) = self.fills.as_mut() {
            if id == t.mount.info().mount_id {
                t.attempts.invalidate();
                return;
            }
        }
        if let Some(path) = path {
            self.invalidate_fill(path);
        }
    }
    fn trial(&mut self) -> FsResult<&mut Trial> {
        self.fills
            .as_deref_mut()
            .ok_or_else(|| FsError::common("cache fill disabled"))
    }
}

fn stale() -> FsError {
    FsError::common("stale cache fill")
}

impl MasterFilesystem {
    fn fill_epoch(&self, d: &FsDir) -> FsResult<Epoch> {
        self.master_monitor.check_serving()?;
        Ok(Epoch {
            term: self.master_monitor.term(),
            leadership: self
                .master_monitor
                .follower_readiness_snapshot()
                .leadership_epoch,
            restore: d.preapply_epoch(),
        })
    }

    /// The isolated harness supplies the trusted mount and owns both endpoints.
    #[cfg(test)]
    pub fn enable_fill_trial(
        &self,
        mount: EligibleMount,
        generation: u64,
        ttl: Duration,
    ) -> FsResult<()> {
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        let root = &mount.info().cv_path;
        if root == "/" || root.ends_with('/') || d.fills.is_some() {
            return err_box!("invalid or duplicate trial mount");
        }
        Self::check_fill_mount(&d, &mount)?;
        let attempts = Attempts::new(epoch, generation, 64, ttl).ok_or_else(stale)?;
        d.fills = Some(Box::new(Trial { mount, attempts }));
        Ok(())
    }

    fn check_fill_mount(d: &FsDir, m: &EligibleMount) -> FsResult<()> {
        let info = d.get_mount_point(m.info().mount_id)?.ok_or_else(stale)?;
        if d.get_mount_table()?.iter().any(|other| {
            other.mount_id != info.mount_id
                && (other.bind_of == Some(info.mount_id) || below(&info.cv_path, &other.cv_path))
        }) || info.cv_path != m.info().cv_path
            || info.load_hint_fingerprint().map_err(|_| stale())? != m.fingerprint()
        {
            return Err(stale());
        }
        Ok(())
    }

    pub fn fill_generation(&self) -> FsResult<u64> {
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        let trial = d.trial()?;
        if trial.attempts.epoch != epoch {
            return Err(stale());
        }
        Ok(trial.attempts.generation())
    }

    /// Local dispatcher for an already verified ReadView. Both steps share
    /// the namespace guard. A missing parent is never created by a fill.
    pub fn claim_fill(&self, v: &ReadView<'_>, r: &AcquireReadThroughRequest) -> FsResult<Attempt> {
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        Self::check_fill_mount(&d, v.mount)?;
        self.check_path_length(v.target)?;
        let path = self.resolve_path(&d, v.target)?;
        if path.canonical_path() != v.target || path.is_full() {
            return Err(stale());
        }
        let parent = path
            .get_inode(-2)
            .filter(|p| p.is_dir())
            .ok_or_else(stale)?
            .id();
        let t = d.trial()?;
        if epoch != t.attempts.epoch
            || v.mount.info().mount_id != t.mount.info().mount_id
            || t.mount.fingerprint() != v.mount.fingerprint()
        {
            return Err(stale());
        }
        let grant = t
            .attempts
            .issue(Instant::now(), v, r)
            .map_err(|_| stale())?;
        t.attempts
            .claim(Instant::now(), v, &grant.ticket, parent)
            .map_err(|_| stale())
    }

    pub fn fill_phase(&self, a: &Attempt) -> FsResult<Phase> {
        self.check_attempt(&mut self.fs_dir.write(), a)
    }

    fn check_attempt(&self, d: &mut FsDir, a: &Attempt) -> FsResult<Phase> {
        let epoch = self.fill_epoch(d)?;
        let m = &d.fills.as_ref().ok_or_else(stale)?.mount;
        Self::check_fill_mount(d, m)?;
        if !a.object.matches_mount(m) {
            return Err(stale());
        }
        d.trial()?
            .attempts
            .phase(Instant::now(), epoch, a)
            .map_err(|_| stale())
    }
}

#[cfg(test)]
#[path = "cache_publish/tests.rs"]
mod tests;
