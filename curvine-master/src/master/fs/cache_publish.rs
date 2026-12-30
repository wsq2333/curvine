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
    admission::FillHealth,
    attempt::{Attempt, Attempts, Epoch, Phase},
    authority::ReadView,
};
use curvine_config::read_through::EligibleMount;
use curvine_proto::AcquireReadThroughRequest;
use std::time::Instant;

#[cfg(test)]
#[path = "cache_publish/recovery.rs"]
mod recovery;

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrialState {
    Running,
    Halted,
    #[cfg(test)]
    Reconciling,
}

const STAGE_WRITER_LIMIT: usize = 1_024;
// A 30 s trial can admit 30k distinct requests without retaining their paths.
const REPLAY_LIMIT: usize = 32_768;

struct StageWriter {
    attempt: String,
    worker: u32,
    session: String,
    lease: Weak<()>,
}
pub(crate) struct Trial {
    multi: bool,
    mount: EligibleMount,
    attempts: Attempts,
    staging: String,
    root_id: Option<i64>,
    state: TrialState,
    // Authorization to bypass only the fill, scoped to this mount generation.
    paused_at: Option<u64>,
    #[cfg(test)]
    pub(super) fail_location_write: bool,
    deletion: Option<PendingDelete>,
    ttl_ms: i64,
    current: std::collections::HashMap<(u32, usize), Stage>,
    writers: std::collections::HashMap<i64, StageWriter>,
    tracker: Weak<Mutex<NewCacheFiles>>,
    eligible: std::collections::HashMap<(u32, usize), i64>,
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
                t.fence()
            }
        }
    }
    pub(crate) fn invalidate_mount(&mut self, id: u32, path: Option<&str>) {
        if let Some(t) = self.fills.as_mut() {
            if id == t.mount.info().mount_id {
                t.fence();
                return;
            }
        }
        if let Some(path) = path {
            self.invalidate_fill(path);
        }
    }
    fn trial(&mut self) -> FsResult<&mut Trial> {
        let t = self.cleanup_trial()?;
        if t.state != TrialState::Running {
            return Err(stale());
        }
        Ok(t)
    }

    fn check_fill_deadline(&mut self, now: Instant) {
        if self.fills.as_ref().is_some_and(|t| {
            self.journal_writer
                .fill_overdue(now, Duration::from_millis(t.ttl_ms as u64))
        }) {
            self.pause_fill(FillHealth::JournalDeadline, "journal deadline");
        }
    }

    fn check_writers(&mut self, wm: &WorkerManager) -> FsResult<()> {
        let now = Instant::now();
        let lost = self.fills.as_ref().is_some_and(|t| {
            t.current.values().any(|s| {
                s.issued.is_some_and(|until| {
                    now >= until
                        || t.writers.get(&s.inode).is_none_or(|w| {
                            w.attempt != s.marker.attempt
                                || w.lease.strong_count() == 0
                                || wm.get_worker(w.worker).is_none_or(|node| {
                                    !node.is_live() || node.worker_session_id != w.session
                                })
                        })
                })
            })
        });
        if lost {
            self.pause_fill(
                FillHealth::WriterUnproven,
                "writable grant without writer exit proof",
            );
            return Err(stale());
        }
        Ok(())
    }

    fn pause_fill(&mut self, health: FillHealth, reason: &'static str) {
        if let Some(t) = self.fills.as_mut() {
            if t.state == TrialState::Running && t.multi {
                t.revoke();
                t.paused_at = Some(t.attempts.generation());
                t.state = TrialState::Halted;
                health.report();
                log::warn!("read-through paused: {}", reason);
            } else if !t.multi {
                self.halt_fill();
            }
        }
    }

    fn cleanup_trial(&mut self) -> FsResult<&mut Trial> {
        self.check_fill_deadline(Instant::now());
        if self
            .fills
            .as_ref()
            .is_some_and(|t| t.state == TrialState::Halted)
        {
            return Err(stale());
        }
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
        self.install_fill_trial(mount, generation, ttl, TrialState::Running)
    }
    pub(crate) fn serving_epoch(&self) -> FsResult<Epoch> {
        self.fill_epoch(&self.fs_dir.read())
    }
    pub(crate) fn start_poc(
        &self,
        cfg: &curvine_config::read_through::PocConfig,
        ttl: Duration,
    ) -> FsResult<EligibleMount> {
        let info = self
            .fs_dir
            .read()
            .get_mount_point(cfg.mount_id)?
            .ok_or_else(stale)?;
        let mount = cfg.resolve(&info, &self.conf).map_err(|_| stale())?;
        self.install_trial(
            mount.clone(),
            1,
            ttl,
            TrialState::Running,
            cfg.topology
                .as_ref()
                .map(|t| (t.workers.len(), cfg.tuning_file.is_some())),
        )?;
        Ok(mount)
    }

    /// Revalidate a failed activation independently. A mount resolution
    /// failure must never be treated as evidence of leftover staging.
    pub(crate) fn paused_staging(
        &self,
        cfg: &curvine_config::read_through::PocConfig,
        epoch: Epoch,
    ) -> FsResult<bool> {
        let d = self.fs_dir.read();
        if self.fill_epoch(&d)? != epoch {
            return Ok(false);
        }
        let info = d.get_mount_point(cfg.mount_id)?.ok_or_else(stale)?;
        let mount = cfg.resolve(&info, &self.conf).map_err(|_| stale())?;
        Self::check_fill_mount(&d, &mount)?;
        let root = &mount.info().cv_path;
        if self.mount_table.path_is_under_bind_view(root)
            || self.mount_table.bind_view_source_ancestor(root)?.is_some()
        {
            return Ok(false);
        }
        let stage = raw(&d, &format!("{root}/{STAGING}"))?;
        Ok(stage
            .get_last_inode()
            .is_some_and(|n| n.is_stage_root() && !n.children().is_empty()))
    }

    pub(crate) fn poc_access(&self, mount: &EligibleMount) -> FsResult<(u64, bool)> {
        let mut d = self.fs_dir.write();
        Self::check_fill_mount(&d, mount)?;
        let epoch = self.fill_epoch(&d)?;
        d.check_fill_deadline(Instant::now());
        let t = d.fills.as_ref().ok_or_else(stale)?;
        if epoch != t.attempts.epoch || t.mount.fingerprint() != mount.fingerprint() {
            return Err(stale());
        }
        let generation = t.attempts.generation();
        match t.state {
            TrialState::Running => Ok((generation, false)),
            TrialState::Halted if t.multi && t.paused_at == Some(generation) => {
                Ok((generation, true))
            }
            _ => Err(stale()),
        }
    }

    #[cfg(test)]
    fn install_fill_trial(
        &self,
        mount: EligibleMount,
        generation: u64,
        ttl: Duration,
        state: TrialState,
    ) -> FsResult<()> {
        self.install_trial(mount, generation, ttl, state, None)
    }
    fn install_trial(
        &self,
        mount: EligibleMount,
        mut generation: u64,
        ttl: Duration,
        state: TrialState,
        workers: Option<(usize, bool)>,
    ) -> FsResult<()> {
        let multi = workers.is_some();
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        let root = &mount.info().cv_path;
        // A stale local pre-apply, writer or delete is not evidence of a clean handoff.
        if let Some(old) = d.fills.as_ref() {
            if !multi
                || !old.multi
                || old.attempts.epoch == epoch
                || old.state != TrialState::Running
                || old.mount.fingerprint() != mount.fingerprint()
                || old.deletion.is_some()
                || old.attempts.live_writer()
                || !old.writers.is_empty()
                || d.journal_writer
                    .fill_overdue(Instant::now(), Duration::ZERO)
            {
                return Err(stale());
            }
            generation = old.attempts.generation().checked_add(1).ok_or_else(stale)?;
        }
        if root == "/" || root.ends_with('/') {
            return err_box!("invalid or duplicate trial mount");
        }
        Self::check_fill_mount(&d, &mount)?;
        let mut attempts = Attempts::new(epoch, generation, REPLAY_LIMIT, ttl).ok_or_else(stale)?;
        let (count, tunable) = workers.unwrap_or((1, false));
        attempts.set_limit(count, tunable);
        let staging = format!("{root}/{STAGING}");
        if self.mount_table.path_is_under_bind_view(root)
            || self.mount_table.bind_view_source_ancestor(root)?.is_some()
        {
            return Err(stale());
        }
        let inp = raw(&d, &staging)?;
        // A restarted endpoint cannot certify an old writer's exit. Only
        // explicit recovery may reconcile its disk and journal inventory.
        if state == TrialState::Running
            && inp
                .get_last_inode()
                .is_some_and(|n| n.is_dir() && !n.children().is_empty())
        {
            #[cfg(all(feature = "read-through-poc", feature = "fault-injection"))]
            log::warn!("read-through startup blocked by nonempty staging directory");
            return Err(stale());
        }
        let root_id = match inp.get_last_inode() {
            Some(n) if n.is_stage_root() => Some(n.id()),
            Some(_) => return Err(stale()),
            None => None,
        };
        d.fills = Some(Box::new(Trial {
            multi,
            mount,
            attempts,
            staging,
            root_id,
            state,
            paused_at: None,
            #[cfg(test)]
            fail_location_write: false,
            deletion: None,
            ttl_ms: i64::try_from(ttl.as_millis()).map_err(|_| stale())?,
            current: Default::default(),
            writers: Default::default(),
            tracker: Arc::downgrade(&self.new_cache_files),
            eligible: Default::default(),
        }));
        if multi && state == TrialState::Running {
            FillHealth::Running.report();
        }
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
        self.claim_fill_with_limits(v, r, None)
    }

    pub(crate) fn claim_fill_with_limits(
        &self,
        v: &ReadView<'_>,
        r: &AcquireReadThroughRequest,
        limits: Option<&curvine_config::read_through_tuning::Limits>,
    ) -> FsResult<Attempt> {
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        d.check_writers(&self.worker_manager.read())?;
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
        // An abandoned pending allocation still owns the journal slot.
        let pending = d
            .journal_writer
            .fill_overdue(Instant::now(), Duration::ZERO);
        // Only grow journal storage; admission can shrink independently of
        // outstanding AddBlock and Rename proofs.
        if limits.is_some_and(|l| l.revision != 0) {
            d.journal_writer.enable_parallel_fills();
        }
        let room = d.journal_writer.allocation_room(|path| {
            d.fills.as_ref().is_some_and(|t| {
                t.current.values().any(|s| {
                    // Rename removes the stage writer before Raft apply. Its
                    // observer still needs the ACK unless Free fenced the generation.
                    s.path == path
                        && ((s.sealed.is_some()
                            && !t.writers.contains_key(&s.inode)
                            && s.marker.generation == t.attempts.generation())
                            || t.writers
                                .get(&s.inode)
                                .is_some_and(|w| w.lease.strong_count() != 0))
                })
            })
        });
        let t = d.trial()?;
        if !room
            || (t.multi && !t.attempts.parallel() && (t.deletion.is_some() || pending))
            || epoch != t.attempts.epoch
            || v.mount.info().mount_id != t.mount.info().mount_id
            || t.mount.fingerprint() != v.mount.fingerprint()
        {
            return Err(stale());
        }
        if let Some(limits) = limits.filter(|l| l.revision != 0 && t.multi) {
            t.attempts.tune(limits);
        }
        t.attempts
            .acquire(Instant::now(), v, r, parent)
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

const STAGING: &str = ".curvine-rt-stage";
pub(crate) const MARK: &str = "\0curvine.rt.v1";

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Clone)]
struct Marker {
    attempt: String,
    target: String,
    parent: i64,
    root: i64,
    mount: u32,
    generation: u64,
    fingerprint: String,
    etag: String,
    len: i64,
    created: i64,
    deadline: i64,
}
struct Stage {
    path: String,
    inode: i64,
    marker: Marker,
    block: Option<LocatedBlock>,
    // Set before sending a writable reply. Only joined Abort or Seal clears it.
    issued: Option<Instant>,
    sealed: Option<Receipt>,
}

fn raw(d: &FsDir, path: &str) -> FsResult<InodePath> {
    Ok(InodePath::resolve(d.root_ptr(), path, &d.store)?)
}

impl InodeView {
    pub(crate) fn is_stage_root(&self) -> bool {
        self.is_dir()
            && self.name() == STAGING
            && self
                .x_attr()
                .is_ok_and(|x| x.get(MARK).is_some_and(|b| b == b"root-v1"))
    }
}

impl FsDir {
    pub(crate) fn hidden_stage(&self, inp: &InodePath) -> bool {
        inp.get_inodes().iter().any(|n| n.is_stage_root())
            || self
                .fills
                .as_ref()
                .is_some_and(|t| below(&t.staging, inp.canonical_path()))
    }
    pub(crate) fn reject_stage(&self, inp: &InodePath) -> FsResult<()> {
        if self.hidden_stage(inp) {
            return err_ext!(FsError::file_not_found(inp.path()));
        }
        Ok(())
    }
    /// Derive the target solely from the guarded, internal writer record.
    pub(super) fn fill_target(&self, id: i64) -> FsResult<Option<(u32, String)>> {
        let t = self.fills.as_ref().ok_or_else(stale)?;
        if !t.multi {
            return Ok(None);
        }
        let w = t.writers.get(&id).ok_or_else(stale)?;
        Ok(Some((w.worker, w.session.clone())))
    }
    pub(crate) fn allocation_owner(&self, path: &str, id: i64) -> FsResult<Option<(u64, u32)>> {
        if !self.allocating_stage(path, id) {
            return Ok(None);
        }
        let term = self.fills.as_ref().ok_or_else(stale)?.attempts.epoch.term;
        Ok(self.fill_target(id)?.map(|(worker, _)| (term, worker)))
    }
    pub(super) fn allocating_stage(&self, path: &str, id: i64) -> bool {
        self.fills
            .as_ref()
            .is_some_and(|t| t.current.values().any(|s| s.path == path && s.inode == id))
    }
    pub(super) fn halt_fill(&mut self) {
        if let Some(t) = self.fills.as_mut() {
            t.revoke();
            if t.multi && t.state != TrialState::Halted {
                FillHealth::Halted.report();
            }
            t.paused_at = None;
            t.state = TrialState::Halted;
        }
    }
    pub(super) fn reject_fill_write(&self, path: &str) -> FsResult<()> {
        if self
            .fills
            .as_ref()
            .is_some_and(|t| below(&t.mount.info().cv_path, path))
        {
            return err_ext!(FsError::read_only_msg(
                "exclusive read-through trial".to_owned()
            ));
        }
        Ok(())
    }
    pub(super) fn guard_ancestor(&self, path: &str) -> FsResult<()> {
        if self.fills.as_ref().is_some_and(|t| below(path, &t.staging)) {
            return Err(stale());
        }
        Ok(())
    }

    pub(crate) fn check_stage_id(&self, n: &InodeView) -> FsResult<()> {
        if n.x_attr()?.contains_key(MARK) {
            self.reject_stage(&raw(self, &self.get_inode_path(n.id())?)?)?;
        }
        Ok(())
    }
    fn stage_path(&self, a: &Attempt) -> FsResult<InodePath> {
        let t = self.fills.as_ref().ok_or_else(stale)?;
        let st = t.current.get(&a.slot).ok_or_else(stale)?;
        let inp = raw(self, &st.path)?;
        let n = inp.get_last_inode().ok_or_else(stale)?;
        let p = inp.get_inode(-2).ok_or_else(stale)?;
        if n.id() != st.inode
            || n.name() != a.id
            || st.marker.attempt != a.id
            || !p.is_stage_root()
            || Some(p.id()) != t.root_id
            || !st.marker.matches(n.as_ref())
        {
            return Err(stale());
        }
        Ok(inp)
    }
}
impl Marker {
    fn read(n: &InodeView) -> Option<Self> {
        serde_json::from_slice(n.x_attr().ok()?.get(MARK)?).ok()
    }
    fn matches(&self, n: &InodeView) -> bool {
        Self::read(n).as_ref() == Some(self)
    }
}

impl MasterFilesystem {
    pub fn begin_stage(&self, a: &Attempt) -> FsResult<i64> {
        let mut d = self.fs_dir.write();
        match self.check_attempt(&mut d, a)? {
            Phase::Claimed => (),
            Phase::Writing => return Ok(d.stage_path(a)?.get_last_inode().ok_or_else(stale)?.id()),
            _ => return Err(stale()),
        }
        let t = d.trial()?;
        let root = t.staging.clone();
        if t.writers.len() >= STAGE_WRITER_LIMIT {
            return Err(stale());
        }
        let expected = t.root_id;
        t.current.remove(&a.slot);
        let now = LocalTime::mills() as i64;
        let deadline = now.saturating_add(t.ttl_ms);
        let mut opts = CreateFileOpts::with_create(false);
        opts.replicas = 1;
        opts.client_name = a.id.clone();
        opts.block_size = t.mount.block_size();
        if opts.block_size > InodeFile::MAX_BLOCK_SIZE
            || a.object.length() <= 0
            || a.object.length() > opts.block_size
        {
            return Err(stale());
        }
        opts.storage_policy.ttl_action = t.mount.info().ttl_action;
        opts.storage_policy.ttl_ms = 0;
        if let Some(storage) = t.mount.info().storage_type {
            opts.storage_policy.storage_type = storage;
        }
        let mut parent = raw(&d, &root)?;
        if expected.is_none() && !parent.is_full() {
            let mut dir = MkdirOpts::with_create(false);
            dir.x_attr.insert(MARK.into(), b"root-v1".to_vec());
            parent = d.mkdir(parent, dir).inspect_err(|_| d.halt_fill())?;
        }
        let p = parent.get_last_inode().ok_or_else(stale)?;
        if !p.is_stage_root() || expected.is_some_and(|id| p.id() != id) {
            return Err(stale());
        }
        d.trial()?.root_id = Some(p.id());
        let marker = Marker {
            attempt: a.id.clone(),
            target: a.object.target().into(),
            parent: a.parent,
            root: p.id(),
            mount: a.object.mount_id(),
            generation: a.object.generation(),
            fingerprint: a.object.fingerprint().into(),
            etag: a.object.etag().into(),
            len: a.object.length(),
            created: now,
            deadline,
        };
        opts.x_attr.insert(
            MARK.into(),
            serde_json::to_vec(&marker).map_err(|_| stale())?,
        );
        let path = format!("{root}/{}", a.id);
        let inp = raw(&d, &path)?;
        if inp.is_full() {
            return Err(stale());
        }
        let epoch = self.fill_epoch(&d)?;
        d.trial()?
            .attempts
            .advance(Instant::now(), epoch, a, Phase::Writing)
            .map_err(|_| stale())?;
        let inode = d
            .create_file(inp, opts)
            .inspect_err(|_| d.halt_fill())?
            .get_last_inode()
            .ok_or_else(stale)?
            .id();
        d.trial()?.writers.insert(
            inode,
            StageWriter {
                attempt: a.id.clone(),
                worker: a.worker,
                session: a.session.clone(),
                lease: a.writer(),
            },
        );
        d.trial()?.current.insert(
            a.slot,
            Stage {
                path,
                inode,
                marker,
                block: None,
                issued: None,
                sealed: None,
            },
        );
        Ok(inode)
    }
}

#[derive(Default, Debug)]
pub struct Sweep {
    pub next: Option<String>,
    pub removed: usize,
    pub waiting: usize,
    pub quarantined: usize,
}
impl MasterFilesystem {
    /// Revocation is immediate. The task must also drop its capability after
    /// stopping the writer, before any deletion is scheduled.
    pub fn abort_stage(&self, a: &Attempt) -> FsResult<bool> {
        let mut d = self.fs_dir.write();
        d.check_writers(&self.worker_manager.read())?;
        let t = d.trial()?;
        let aborted = t.attempts.abort(a);
        if aborted {
            if let Some(st) = t
                .current
                .get_mut(&a.slot)
                .filter(|s| s.marker.attempt == a.id)
            {
                st.issued = None;
            }
        }
        Ok(aborted)
    }

    pub(in crate::master) fn abort_unissued(&self, a: &Attempt) -> FsResult<bool> {
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        let t = d.trial()?;
        if !t.multi
            || t.attempts.epoch != epoch
            || t.attempts.generation() != a.object.generation()
            || !t.current.get(&a.slot).is_some_and(|s| {
                s.marker.attempt == a.id && s.sealed.is_none() && s.issued.is_none()
            })
        {
            return Ok(false);
        }
        // abort checks ownership even if the internal grant has expired.
        Ok(t.attempts.abort(a))
    }

    pub fn sweep_stages(&self, cursor: Option<String>, limit: usize) -> FsResult<Sweep> {
        self.sweep_at(cursor, limit, LocalTime::mills() as i64)
    }

    fn sweep_at(&self, cursor: Option<String>, limit: usize, now: i64) -> FsResult<Sweep> {
        self.sweep_verified(cursor, limit, now, |_| false)
    }

    fn sweep_verified(
        &self,
        cursor: Option<String>,
        limit: usize,
        now: i64,
        absent: impl Fn(i64) -> bool,
    ) -> FsResult<Sweep> {
        let mut outcome = Sweep::default();
        let mut d = self.fs_dir.write();
        let epoch = self.fill_epoch(&d)?;
        d.check_writers(&self.worker_manager.read())?;
        let t = d.cleanup_trial()?;
        if epoch != t.attempts.epoch {
            return Err(stale());
        }
        if t.deletion.is_some() {
            return self.poll_stage_delete(&mut d, epoch);
        }
        // Legacy trials have one confirmation lane. Parallel trials protect
        // each live inode below and reserve a separate delete slot.
        if !t.attempts.parallel()
            && (t.attempts.awaiting_publication() || (t.multi && t.attempts.live_writer()))
        {
            outcome.waiting = 1;
            outcome.next = cursor;
            return Ok(outcome);
        }
        let Some(root_id) = t.root_id else {
            return Ok(outcome);
        };
        let root = t.staging.clone();
        let mount = t.mount.clone();
        let generation = t.attempts.generation();

        Self::check_fill_mount(&d, &mount)?;
        let root_path = raw(&d, &root)?;
        let parent = root_path.get_last_inode().ok_or_else(stale)?;
        if parent.id() != root_id || !parent.is_stage_root() {
            return Err(stale());
        }
        let dir = parent.as_dir_ref()?;
        let opts = ListOptions {
            limit: Some(limit.clamp(1, 64)),
            start_after: cursor,
        };
        let (items, more) = dir.list_options(&opts);
        let candidates: Vec<_> = items
            .into_iter()
            .map(|n| (n.name().to_owned(), n.id()))
            .collect();
        if more {
            outcome.next = candidates.last().map(|(name, _)| name.clone());
        }

        for (name, id) in candidates {
            let inp = raw(&d, &format!("{root}/{name}"))?;
            let n = inp.get_last_inode().ok_or_else(stale)?;
            let Some(m) = Marker::read(n.as_ref()) else {
                outcome.quarantined += 1;
                continue;
            };
            if n.id() != id
                || m.attempt != name
                || m.root != root_id
                || m.mount != mount.info().mount_id
                || m.fingerprint != mount.fingerprint()
                || m.generation > generation
                || m.deadline < m.created
                || !below(&mount.info().cv_path, &m.target)
                || inp.get_inode(-2).is_none_or(|p| p.id() != root_id)
                || n.as_file_ref()?.nlink != 1
                || raw(&d, &m.target)?
                    .get_last_inode()
                    .is_some_and(|p| p.id() == id)
            {
                outcome.quarantined += 1;
                continue;
            }
            let trial = d.fills.as_deref().ok_or_else(stale)?;
            let writer = trial.writers.get(&id);
            // Only the recovery harness can certify a previous endpoint stopped.
            if writer.map_or(trial.state == TrialState::Running, |w| {
                w.attempt != name || w.lease.strong_count() != 0
            }) || now < m.deadline
            {
                outcome.waiting += 1;
                continue;
            }
            let path = inp.canonical_path().to_string();
            let file = n.as_file_ref()?;
            let mut saved = DeleteResult::default();
            let replica = match file.blocks.as_slice() {
                [] => None,
                [b] if InodeId::get_id(b.id) == id => {
                    let locs = d.get_locations(b)?;
                    // A completed full report can prune an unwritten allocation
                    // during recovery. Only a fenced, verified empty disk entry
                    // permits metadata-only deletion. No credit is fabricated.
                    if locs.is_empty() && trial.state != TrialState::Running && absent(b.id) {
                        saved.blocks.insert(b.id, locs);
                        None
                    } else {
                        let [loc] = locs.as_slice() else {
                            return Err(stale());
                        };
                        let wm = self.worker_manager.read();
                        let w = wm
                            .get_worker(loc.worker_id)
                            .filter(|w| w.is_live())
                            .ok_or_else(stale)?;
                        if writer.is_some_and(|owner| {
                            owner.worker != loc.worker_id || owner.session != w.worker_session_id
                        }) {
                            drop(wm);
                            d.pause_fill(FillHealth::WriterUnproven, "staging session changed");
                            return Err(stale());
                        }
                        let replica = (b.id, loc.worker_id, w.worker_session_id.clone());
                        saved.blocks.insert(b.id, locs);
                        Some(replica)
                    }
                }
                _ => return Err(stale()),
            };
            if !d.journal_writer.expect_fill(&path, None, epoch.term) {
                outcome.waiting += 1;
                outcome.next = None;
                break;
            }
            // Preserve the identity even if the store mutates before returning an error.
            d.cleanup_trial()?.deletion = Some(PendingDelete {
                epoch,
                inode: id,
                path: path.clone(),
                replica,
                saved,
                dispatched: false,
            });
            let at = LocalTime::mills() as i64;
            let result = d.unprotected_delete(&inp, at).and_then(|del| {
                let p = d.cleanup_trial()?.deletion.as_mut().ok_or_else(stale)?;
                if del.blocks.keys().any(|id| !p.saved.blocks.contains_key(id)) {
                    return Err(stale());
                }
                // Keep the original inline/preallocated location even if the store
                // omitted it from the delete result.
                let locations = std::mem::take(&mut p.saved.blocks);
                p.saved = del;
                p.saved.blocks = locations;
                d.journal_writer.log_delete(&d, &path, at)
            });
            if let Err(e) = result {
                d.halt_fill();
                return Err(e);
            }
            outcome.waiting += 1;
            outcome.next = Some(name);
            break;
        }
        Ok(outcome)
    }

    // The caller polls without retaining a tree guard between invocations.
    fn poll_stage_delete(&self, d: &mut FsDir, epoch: Epoch) -> FsResult<Sweep> {
        let t = d.fills.as_deref().ok_or_else(stale)?;
        let p = t.deletion.as_ref().ok_or_else(stale)?;
        let mut result = Sweep {
            waiting: 1,
            ..Default::default()
        };
        if p.epoch != epoch || d.store.get_inode(p.inode, None)?.is_some() {
            return Err(stale());
        }
        Self::check_fill_mount(d, &t.mount)?;
        // After dispatch the slot may already belong to another rename.
        // The pending replica is tracked independently until its Deleted ACK.
        if !p.dispatched && !d.journal_writer.fill_confirmed(&p.path, None, epoch.term) {
            return Ok(result);
        }
        if let Some((block, worker, session)) = &p.replica {
            let mut wm = self.worker_manager.write();
            if wm
                .get_worker(*worker)
                .is_none_or(|w| !w.is_live() || w.worker_session_id != *session)
            {
                d.pause_fill(FillHealth::Halted, "deletion session lost");
                return Err(stale());
            }
            if !p.dispatched {
                wm.remove_blocks(&p.saved);
                d.cleanup_trial()?
                    .deletion
                    .as_mut()
                    .ok_or_else(stale)?
                    .dispatched = true;
                return Ok(result);
            }
            if wm.block_map.deletion_pending(*worker, *block) {
                return Ok(result);
            }
        }
        let inode = p.inode;
        let t = d.cleanup_trial()?;
        t.writers.remove(&inode);
        t.deletion = None;
        result.waiting = 0;
        result.removed = 1;
        Ok(result)
    }
}
struct PendingDelete {
    epoch: Epoch,
    inode: i64,
    path: String,
    replica: Option<(i64, u32, String)>,
    saved: DeleteResult,
    dispatched: bool,
}
impl FsDir {
    pub(super) fn defers_stage_delete(&self, block: i64) -> bool {
        self.fills
            .as_ref()
            .and_then(|t| t.deletion.as_ref())
            .is_some_and(|p| !p.dispatched && p.saved.blocks.contains_key(&block))
    }
}

/// Trusted write-task completion, never a client supplied list of blocks.
#[derive(Clone, PartialEq, Eq)]
pub struct Receipt {
    pub block: i64,
    pub worker: u32,
    pub session: String,
    pub storage: StorageType,
    pub offset: i64,
    pub contiguous: i64,
    pub eof: bool,
    pub closed: bool,
    pub etag: String,
    pub ufs_mtime: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Publication {
    Published,
    AlreadyPublished,
    Stale,
    Conflict,
    Unknown,
}

// Disk is a placement request. Only the final local device type belongs in
// a receipt. Never accept a cross-device fallback for an explicit policy.
fn accepts_fill_storage(request: StorageType, actual: StorageType) -> bool {
    matches!(actual, StorageType::Ssd | StorageType::Hdd)
        && (request == StorageType::Disk || request == actual)
}
impl Stage {
    fn check_receipt(&self, a: &Attempt, r: &Receipt) -> FsResult<()> {
        let b = self.block.as_ref().ok_or_else(stale)?;
        if b.id != r.block
            || b.locs.len() != 1
            || b.locs[0].worker_id != a.worker
            || b.has_spdk
            || r.worker != a.worker
            || r.session != a.session
            || !accepts_fill_storage(b.storage_type, r.storage)
            || r.offset != 0
            || !r.eof
            || !r.closed
            || r.contiguous != a.object.length()
            || r.etag != a.object.etag()
            || r.ufs_mtime <= 0
        {
            return Err(stale());
        }
        Ok(())
    }
    fn verify_sealed(&self, d: &FsDir, n: &InodeView, a: &Attempt) -> FsResult<()> {
        let r = self.sealed.as_ref().ok_or_else(stale)?;
        self.check_receipt(a, r)?;
        let f = n.as_file_ref()?;
        if n.id() != self.inode
            || !self.marker.matches(n)
            || !f.is_complete()
            || f.nlink() != 1
            || f.block_ids() != [r.block]
            || f.len != r.contiguous
            || f.compute_len() != r.contiguous
            || n.is_expired()?
            || !f.storage_policy.both_exists()
            || f.storage_policy.ufs_mtime != r.ufs_mtime
        {
            return Err(stale());
        }
        let locs = d.store.get_file_locations_with_inline(f)?;
        if locs.get(&r.block).is_none_or(|v| {
            v.len() != 1 || v[0].worker_id != a.worker || v[0].storage_type != r.storage
        }) {
            return Err(stale());
        }
        Ok(())
    }
}
fn live(wm: &WorkerManager, a: &Attempt) -> FsResult<()> {
    if wm
        .get_worker(a.worker)
        .is_none_or(|w| !w.is_live() || w.worker_session_id != a.session)
    {
        return Err(stale());
    }
    Ok(())
}
impl MasterFilesystem {
    pub fn seal_stage(&self, a: &Attempt, r: Receipt) -> FsResult<()> {
        self.seal_stage_if(a, r, || Ok(()))
    }

    pub(in crate::master) fn seal_stage_if(
        &self,
        a: &Attempt,
        r: Receipt,
        admit: impl FnOnce() -> FsResult<()>,
    ) -> FsResult<()> {
        let mut d = self.fs_dir.write();
        let wm = self.worker_manager.read();
        d.check_writers(&wm)?;
        let phase = self.check_attempt(&mut d, a)?;
        let src = d.stage_path(a)?;
        let mut n = src.get_last_inode().ok_or_else(stale)?;
        let t = d.trial()?;
        let st = t.current.get(&a.slot).ok_or_else(stale)?;
        st.check_receipt(a, &r)?;
        live(&wm, a)?;
        if phase == Phase::Sealed && st.sealed.as_ref() == Some(&r) {
            return Ok(());
        }
        let file = n.as_file_ref()?;
        if phase != Phase::Writing
            || file.nlink() != 1
            || file.block_ids() != [r.block]
            || file.is_complete()
        {
            return Err(stale());
        }
        let attrs = SetAttrOpts {
            ufs_mtime: Some(r.ufs_mtime),
            ttl_ms: Some(t.mount.info().ttl_ms),
            ttl_action: Some(t.mount.info().ttl_action),
            mtime: Some(LocalTime::mills() as i64),
            ..Default::default()
        };
        let commit = CommitBlock {
            block_id: r.block,
            block_len: r.contiguous,
            locations: vec![BlockLocation::new(r.worker, r.storage)],
        };
        let settlement = WorkerManager::settle_snapshot(std::slice::from_ref(&commit));
        admit()?;
        d.complete_file(
            src.path(),
            &mut n,
            r.contiguous,
            vec![commit],
            &a.id,
            false,
            Some(attrs),
            None,
        )
        .inspect_err(|_| d.halt_fill())?;
        drop(wm);
        let result = (|| {
            let epoch = self.fill_epoch(&d)?;
            let t = d.trial()?;
            let st = t.current.get_mut(&a.slot).ok_or_else(stale)?;
            st.sealed = Some(r);
            st.issued = None;
            t.attempts
                .advance(Instant::now(), epoch, a, Phase::Sealed)
                .map_err(|_| stale())
        })();
        drop(d);
        // The block is already closed, even if leadership changed before publication.
        let mut wm = self.worker_manager.write();
        if live(&wm, a).is_ok() {
            wm.settle_committed_blocks(&settlement);
        }
        result
    }

    pub fn publish_stage(&self, a: &Attempt) -> FsResult<Publication> {
        self.publish_stage_if(a, || Ok(()))
    }

    pub(in crate::master) fn publish_stage_if(
        &self,
        a: &Attempt,
        admit: impl FnOnce() -> FsResult<()>,
    ) -> FsResult<Publication> {
        self.update_publication(a, Some(admit))
    }

    /// A missing Status must not pin a committed rename forever. Confirmation
    /// has no authority to start a rename, even if the original lease is live.
    pub(in crate::master) fn confirm_publication(&self, a: &Attempt) -> FsResult<Publication> {
        self.update_publication(a, None::<fn() -> FsResult<()>>)
    }

    fn update_publication(
        &self,
        a: &Attempt,
        admit: Option<impl FnOnce() -> FsResult<()>>,
    ) -> FsResult<Publication> {
        let mut d = self.fs_dir.write();
        let confirm_only = admit.is_none();
        let outcome = self.publish_stage_locked(&mut d, a, admit)?;
        if outcome == Publication::Published
            && self.conf.read_cache_reservation_enabled
            && (!confirm_only || live(&self.worker_manager.read(), a).is_ok())
        {
            let completion = self.enroll_fill(&mut d, a).ok().flatten();
            drop(d);
            if let Some(c) = completion {
                // The cache is already committed. An optional proof can only save credit.
                if self.publish_cache_completion(c).is_err() {
                    self.revoke_fill_credit(a);
                }
            }
        }
        Ok(outcome)
    }

    fn publish_stage_locked(
        &self,
        d: &mut FsDir,
        a: &Attempt,
        admit: Option<impl FnOnce() -> FsResult<()>>,
    ) -> FsResult<Publication> {
        use Publication::*;
        if d.fills.as_ref().is_some_and(|t| {
            t.state == TrialState::Halted
                && t.current
                    .get(&a.slot)
                    .is_some_and(|s| s.marker.attempt == a.id)
        }) {
            return Ok(Unknown);
        }
        let Ok(phase) = self.check_attempt(d, a) else {
            return Ok(Stale);
        };
        if admit.is_none() && phase != Phase::Publishing {
            return Ok(Unknown);
        }
        let target = raw(d, a.object.target())?;
        if target.get_inode(-2).is_none_or(|p| p.id() != a.parent) {
            return Ok(Stale);
        }
        let st = d
            .fills
            .as_ref()
            .and_then(|t| t.current.get(&a.slot))
            .ok_or_else(stale)?;
        if st.marker.attempt != a.id {
            return Ok(Stale);
        }
        if let Some(n) = target.get_last_inode() {
            if n.id() != st.inode {
                return Ok(Conflict);
            }
            if !matches!(phase, Phase::Publishing | Phase::Confirmed)
                || st.verify_sealed(d, n.as_ref(), a).is_err()
            {
                return Ok(Stale);
            }
            let epoch = self.fill_epoch(d)?;
            // A historical confirmation attests the applied namespace change,
            // never the current liveness of that replica. RPCs still require it.
            if admit.is_some() && live(&self.worker_manager.read(), a).is_err() {
                return Ok(Stale);
            }
            if phase == Phase::Confirmed {
                return Ok(AlreadyPublished);
            }
            if !d
                .journal_writer
                .fill_confirmed(&st.path, Some(a.object.target()), epoch.term)
            {
                return Ok(Unknown);
            }
            d.trial()?
                .attempts
                .advance(Instant::now(), epoch, a, Phase::Confirmed)
                .map_err(|_| stale())?;
            return Ok(Published);
        }
        if phase == Phase::Publishing {
            return Ok(Unknown);
        }
        let Some(admit) = admit else {
            return Ok(Unknown);
        };
        if phase != Phase::Sealed {
            return Ok(Stale);
        }
        let src = d.stage_path(a)?;
        let n = src.get_last_inode().ok_or_else(stale)?;
        let wm = self.worker_manager.read();
        if live(&wm, a).is_err() || st.verify_sealed(d, n.as_ref(), a).is_err() {
            return Ok(Stale);
        }
        let epoch = self.fill_epoch(d)?;
        let now = Instant::now();
        if d.trial()?.attempts.phase(now, epoch, a) != Ok(Phase::Sealed) {
            return Ok(Stale);
        }
        d.check_writers(&wm)?;
        let t = d.trial()?;
        if let Some(p) = t.deletion.as_ref().filter(|_| !t.attempts.parallel()) {
            if !p.dispatched {
                return Ok(Unknown);
            }
            // Publishing behind a pending delete is safe only on the same
            // live worker session, checked above under the worker guard.
            if !matches!(&p.replica, Some((_, worker, session)) if *worker == a.worker && *session == a.session)
            {
                d.halt_fill();
                return Ok(Unknown);
            }
        }
        // Fence only a new rename, under both guards. Once an intent has
        // been issued, expiry must not turn an unknown outcome into an abort.
        admit()?;
        if !d
            .journal_writer
            .expect_fill(src.path(), Some(target.path()), epoch.term)
        {
            return Ok(Unknown);
        }
        if d.trial()?
            .attempts
            .advance(now, epoch, a, Phase::Publishing)
            .is_err()
        {
            return Ok(Stale);
        }

        // No public rename: both lookups, the final fence and the batch share one guard.
        let inode = n.id();
        if d.rename(&src, &target, RenameFlags::NO_REPLACE).is_err() {
            d.halt_fill();
        } else if let Some(t) = d.fills.as_mut() {
            t.writers.remove(&inode);
        }
        Ok(Unknown)
    }
}

impl MasterFilesystem {
    pub(crate) fn check_fill_writers(&self) -> FsResult<()> {
        let mut d = self.fs_dir.write();
        d.check_writers(&self.worker_manager.read())
    }

    pub(crate) fn authorize_writer(&self, a: &Attempt, until: Instant) -> FsResult<()> {
        let mut d = self.fs_dir.write();
        let wm = self.worker_manager.read();
        d.check_writers(&wm)?;
        live(&wm, a)?;
        if self.check_attempt(&mut d, a)? != Phase::Writing || Instant::now() >= until {
            return Err(stale());
        }
        d.stage_path(a)?;
        let st = d.trial()?.current.get_mut(&a.slot).ok_or_else(stale)?;
        if st.issued.is_some_and(|old| old != until) {
            return Err(stale());
        }
        st.issued = Some(until);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn expire_writer(&self, a: &Attempt) {
        if let Some(st) = self
            .fs_dir
            .write()
            .trial()
            .unwrap()
            .current
            .get_mut(&a.slot)
            .filter(|s| s.marker.attempt == a.id && s.issued.is_some())
        {
            st.issued = Some(Instant::now());
        }
    }

    pub(crate) fn allocation_ready(&self, a: &Attempt, block: i64) -> FsResult<bool> {
        let mut d = self.fs_dir.write();
        if !d.trial()?.multi {
            return Ok(true);
        }
        if self.check_attempt(&mut d, a)? != Phase::Writing {
            return Err(stale());
        }
        let src = d.stage_path(a)?;
        let inode = src.get_last_inode().ok_or_else(stale)?;
        let file = inode.as_file_ref()?;
        let [b] = file.blocks.as_slice() else {
            return Err(stale());
        };
        if b.id != block || !matches!(b.locs.as_deref(),Some([l]) if l.worker_id==a.worker) {
            return Err(stale());
        }
        live(&self.worker_manager.read(), a)?;
        Ok(d.journal_writer.allocation_confirmed(
            src.path(),
            self.fill_epoch(&d)?.term,
            block,
            a.worker,
        ))
    }

    pub fn allocate_stage_block(&self, a: &Attempt) -> FsResult<LocatedBlock> {
        let mut d = self.fs_dir.write();
        if self.check_attempt(&mut d, a)? != Phase::Writing {
            return Err(stale());
        }
        let src = d.stage_path(a)?;
        let inode = src.get_last_inode().ok_or_else(stale)?;
        let f = inode.as_file_ref()?;
        {
            let wm = self.worker_manager.read();
            live(&wm, a)?;
            if (!d.trial()?.multi && wm.worker_map.workers.len() != 1)
                || !matches!(
                    f.storage_policy.storage_type,
                    StorageType::Disk | StorageType::Ssd | StorageType::Hdd
                )
            {
                return Err(stale());
            }
        }
        if let Some(b) = &d.trial()?.current.get(&a.slot).ok_or_else(stale)?.block {
            if f.block_ids() != [b.id] {
                return Err(stale());
            }
            return Ok(b.clone());
        }
        // Never allocate a second block on an ambiguous previous write.
        if !f.blocks.is_empty() || f.is_complete() {
            return Err(stale());
        }
        let b = match self.allocate_block(
            &mut d,
            src.path(),
            inode,
            ClientAddress::default(),
            vec![],
            vec![],
            0,
        ) {
            Ok(b) => b,
            Err(e) => {
                if let Ok(t) = d.trial() {
                    t.attempts.abort(a);
                }
                return Err(e);
            }
        };
        let wm = self.worker_manager.read();
        if b.has_spdk
            || b.locs.len() != 1
            || b.locs[0].worker_id != a.worker
            || live(&wm, a).is_err()
            || self.check_attempt(&mut d, a).is_err()
        {
            d.trial()?.attempts.abort(a);
            return Err(stale());
        }
        d.trial()?.current.get_mut(&a.slot).ok_or_else(stale)?.block = Some(b.clone());
        Ok(b)
    }
}

impl Trial {
    fn revoke(&mut self) {
        if let Some(tracker) = self.tracker.upgrade() {
            let mut tracker = tracker.lock();
            for (_, id) in self.eligible.drain() {
                tracker.files.remove(&id);
            }
        }
    }
    fn revoke_slot(&mut self, slot: (u32, usize)) {
        if let (Some(id), Some(tracker)) = (self.eligible.remove(&slot), self.tracker.upgrade()) {
            tracker.lock().files.remove(&id);
        }
    }
    fn fence(&mut self) {
        self.revoke();
        self.attempts.invalidate();
    }
}
impl Drop for Trial {
    fn drop(&mut self) {
        self.revoke()
    }
}
impl MasterFilesystem {
    fn revoke_fill_credit(&self, a: &Attempt) {
        if let Some(t) = self.fs_dir.write().fills.as_mut() {
            if t.current.get(&a.slot).is_some_and(|s| {
                s.marker.attempt == a.id && t.eligible.get(&a.slot) == Some(&s.inode)
            }) {
                t.revoke_slot(a.slot);
            }
        }
    }
    fn enroll_fill(&self, d: &mut FsDir, a: &Attempt) -> FsResult<Option<CacheCompletion>> {
        if self.check_attempt(d, a)? != Phase::Confirmed {
            return Ok(None);
        }
        let target = raw(d, a.object.target())?;
        let n = target.get_last_inode().ok_or_else(stale)?;
        let st = d
            .fills
            .as_ref()
            .and_then(|t| t.current.get(&a.slot))
            .ok_or_else(stale)?;
        st.verify_sealed(d, n.as_ref(), a)?;
        let f = n.as_file_ref()?;
        if f.storage_policy.ttl_action != TtlAction::Delete {
            return Ok(None);
        }
        let block = f.blocks[0].id;
        // Keep one optional completion per writer slot. Revocation
        // drops the lease only. It never changes the worker's reservation.
        d.trial()?.revoke_slot(a.slot);
        let events = {
            let mut tracker = self.cache_creation_tracker();
            if tracker.files.contains_key(&f.id) {
                return Ok(None);
            }
            let events = tracker.insert(f.id);
            if let Some(entry) = tracker.files.get_mut(&f.id) {
                entry.closed = true;
            }
            events
        };
        if let Ok(metrics) = Master::get_metrics() {
            metrics.read_cache_reservation.record(events)
        }
        d.trial()?.eligible.insert(a.slot, f.id);
        let mut completion = self.cache_completion(f);
        if let Some(c) = completion.as_mut() {
            c.fill = Some((a.worker, a.session.clone(), block))
        }
        Ok(completion)
    }
}
