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

//! Explicit recovery for the isolated, single-worker harness. A recovery
//! always uses a different JournalSystem. The caller joins the only writer,
//! drains proposals and supplies the committed prefix, never the old live DB.
use super::*;
use crate::master::journal::JournalLoader;
use curvine_storage_local::{Dataset, VfsDataset};

pub(super) struct Retired {
    mount: EligibleMount,
    writer: Arc<crate::master::journal::JournalWriter>,
    generation: u64,
    marker: Option<Marker>,
    inode: Option<i64>,
    block: Option<i64>,
    session: String,
    worker: u32,
}

impl MasterFilesystem {
    // Called after joining the isolated local writer. On a cold restart the
    // harness must also have fenced the old endpoint before supplying its
    // last known identity. No production cross-process handoff is implied.
    pub(super) fn retire_fill_trial(&self, worker: u32, session: &str) -> FsResult<Retired> {
        let mut d = self.fs_dir.write();
        let writer = d.journal_writer.clone();
        let t = d.fills.as_mut().ok_or_else(stale)?;
        t.state = TrialState::Halted;
        t.revoke();
        if t.attempts.live_writer() || session.is_empty() {
            return Err(stale());
        }
        let wm = self.worker_manager.read();
        if wm
            .get_worker(worker)
            .is_none_or(|w| w.worker_session_id != session)
        {
            return Err(stale());
        }
        if t.current.len() > 1
            || t.writers
                .values()
                .any(|w| w.worker != worker || w.session != session)
        {
            return Err(stale());
        }
        let stage = t.current.get(&(worker, 0));
        Ok(Retired {
            mount: t.mount.clone(),
            writer,
            generation: t.attempts.generation().checked_add(1).ok_or_else(stale)?,
            marker: stage.map(|s| s.marker.clone()),
            inode: stage.map(|s| s.inode),
            block: stage.and_then(|s| s.block.as_ref().map(|b| b.id)),
            session: session.into(),
            worker,
        })
    }
}

pub(super) struct Recovery {
    pub(super) fs: MasterFilesystem,
    old: Retired,
    loader: JournalLoader,
    epoch: Epoch,
    round: u64,
    done: Option<Publication>,
}

impl Retired {
    pub(super) fn recover_fill_trial(
        self,
        fresh: &JournalSystem,
        source: &JournalLoader,
    ) -> FsResult<Recovery> {
        let fs = fresh.fs();
        let loader = fresh.journal_loader();
        if fs.fs_dir.read().fills.is_some() {
            return Err(stale());
        }
        // Rebuild in an empty test database, never by applying on top of
        // the locally mutated namespace. Use normal replay, not local skip.
        loader.replay_fill_from(source, &self.writer)?;
        fs.install_fill_trial(
            self.mount.clone(),
            self.generation,
            Duration::from_secs(30),
            TrialState::Reconciling,
        )?;
        fs.recovery_reports
            .set(RwLock::new(()))
            .map_err(|_| stale())?;
        let epoch = fs
            .fs_dir
            .read()
            .fills
            .as_ref()
            .ok_or_else(stale)?
            .attempts
            .epoch;
        Ok(Recovery {
            fs,
            old: self,
            epoch,
            loader,
            round: 0,
            done: None,
        })
    }
}

impl Recovery {
    fn snapshot(disk: &VfsDataset) -> FsResult<Vec<BlockReportInfo>> {
        let mut blocks = Vec::new();
        for b in disk.all_blocks() {
            if b.is_quarantined() || b.is_transitioning() {
                return Err(stale());
            }
            blocks.push(BlockReportInfo::new(
                b.id(),
                if b.is_final() {
                    BlockReportStatus::Finalized
                } else {
                    BlockReportStatus::Writing
                },
                b.storage_type(),
                b.len(),
            ));
        }
        Ok(blocks)
    }

    // Called exclusively, before even collecting a report round or changing
    // a quarantine marker. An invalidated snapshot must have no side effects.
    fn inventory(&mut self, blocks: Vec<BlockReportInfo>) -> FsResult<bool> {
        let fs = &self.fs;
        let old = &self.old;
        if !fs.is_full_block_reconcile_current(old.worker, 0) {
            return Err(stale());
        }
        Self::check_epoch(fs, &fs.fs_dir.read(), self.epoch, old)?;
        {
            let wm = fs.worker_manager.read();
            let w = wm.get_worker(old.worker).ok_or_else(stale)?;
            if !w.is_live() || w.worker_session_id != old.session {
                return Err(stale());
            }
        }
        self.round = self.round.checked_add(1).ok_or_else(stale)?;
        let cluster = curvine_config::ClusterConf::default().cluster_id;
        // The recovery caller reserved generation zero. Real queued jobs
        // start at one. A duplicate round cannot stand in for an actual prune.
        let mut pruned = false;
        let reply = fs.block_report_with(
            BlockReportList {
                cluster_id: cluster,
                worker_id: old.worker,
                full_report: true,
                report_id: self.round,
                batch_index: Some(0),
                total_len: blocks.len() as u64,
                blocks,
            },
            None,
            |fs, worker, ids, _| {
                fs.reconcile_full_block_report(worker, 0, ids)?;
                pruned = true;
                Ok(())
            },
        )?;
        if !pruned || reply.restart_full_report || !reply.delete_blocks.is_empty() {
            return Ok(false);
        }
        Ok(true)
    }

    fn confirm_capacity(&self, disk: &VfsDataset) -> FsResult<bool> {
        let old = &self.old;
        let fs = &self.fs;
        let cluster = curvine_config::ClusterConf::default().cluster_id;
        let storage = disk.get_and_check_storages();
        if storage.len() != 1
            || storage[0].failed
            || storage[0].available < 0
            || storage[0].capacity <= 0
        {
            return Err(stale());
        }
        let mut wm = fs.worker_manager.write();
        let addr = wm
            .get_worker(old.worker)
            .filter(|w| w.is_live() && w.worker_session_id == old.session)
            .ok_or_else(stale)?
            .address
            .clone();
        let commands = wm.heartbeat(
            &cluster,
            HeartbeatStatus::Running,
            addr,
            1,
            old.session.clone(),
            Default::default(),
            String::new(),
            0,
            storage,
            None,
        )?;
        Ok(!commands
            .iter()
            .any(|c| matches!(c, WorkerCommand::DeleteBlock(_))))
    }

    pub(super) fn reconcile(&mut self, disk: &VfsDataset, now: i64) -> FsResult<Publication> {
        self.loader.check_fill_replay()?;
        {
            let d = self.fs.fs_dir.read();
            if self.fs.fill_epoch(&d)? != self.epoch {
                return Err(stale());
            }
            if let Some(result) = self.done {
                return Ok(result);
            }
            if !d
                .fills
                .as_ref()
                .is_some_and(|t| t.state == TrialState::Reconciling)
            {
                return Err(stale());
            }
        }
        if self
            .fs
            .fs_dir
            .read()
            .fills
            .as_ref()
            .is_some_and(|t| t.deletion.is_some())
        {
            self.fs.sweep_at(None, 1, now)?;
            return Ok(Publication::Unknown);
        }
        // Never borrow an async job's result. Invalidation removes this
        // idle entry, and an async successor advances it to a nonzero
        // generation. Neither can be mistaken for a successful empty prune.
        let worker = self.old.worker;
        let registry = self.fs.full_block_reconciles.clone();
        let reports = self.fs.recovery_reports.clone();
        let reports = reports.get().ok_or_else(stale)?;
        {
            let Some(_start) = reports.try_write() else {
                return Ok(Publication::Unknown);
            };
            let mut jobs = registry.lock();
            if jobs.contains_key(&worker) {
                return Ok(Publication::Unknown);
            }
            jobs.insert(
                worker,
                FullBlockReconcileState {
                    generation: 0,
                    running: false,
                    pending: None,
                },
            );
        }
        // Never hold the report guard over disk enumeration. Reports may
        // cancel generation zero here, but cannot overtake us during apply.
        let snapshot = Self::snapshot(disk);
        self.fs.wait_block_report_gate();
        let apply = reports.try_write();
        let result = snapshot.and_then(|blocks| {
            if apply.is_none() {
                return Ok(false);
            }
            self.inventory(blocks)
        });
        // Clean up on every exit, including scan errors and a busy writer.
        let mut jobs = registry.lock();
        if !jobs.get(&worker).is_some_and(|job| job.generation == 0) {
            return Err(stale());
        }
        jobs.remove(&worker);
        if !result? || self.fs.full_report_completed_round(worker) != Some(self.round) {
            return Ok(Publication::Unknown);
        }
        Self::check_epoch(&self.fs, &self.fs.fs_dir.read(), self.epoch, &self.old)?;
        if !self.confirm_capacity(disk)? {
            return Ok(Publication::Unknown);
        }
        // Keep the generation guard across the last session and epoch checks.
        self.finish_recovery(disk, now)
    }

    fn finish_recovery(&mut self, disk: &VfsDataset, now: i64) -> FsResult<Publication> {
        let old = &self.old;
        let fs = &self.fs;
        let mut d = fs.fs_dir.write();
        Self::check_epoch(fs, &d, self.epoch, old)?;
        let t = d.fills.as_ref().ok_or_else(stale)?;
        let root = raw(&d, &t.staging)?;
        if root.get_last_inode().map(|n| n.id()) != t.root_id {
            return Err(stale());
        }
        let has_stages = root.get_last_inode().is_some_and(|n| {
            n.as_dir_ref()
                .is_ok_and(|dir| !dir.list_options(&ListOptions::with_limit(1)).0.is_empty())
        });
        let mut result = Publication::Stale;
        if let Some(m) = &old.marker {
            let target = raw(&d, &m.target)?;
            if target.get_inode(-2).is_none_or(|p| p.id() != m.parent) {
                return Err(stale());
            }
            if let Some(n) = target.get_last_inode() {
                if Some(n.id()) != old.inode {
                    if m.matches(n.as_ref()) {
                        return Err(stale());
                    }
                    result = Publication::Conflict;
                } else {
                    let f = n.as_file_ref()?;
                    let id = old.block.ok_or_else(stale)?;
                    let b = disk.get_readable_block(id).ok_or_else(stale)?;
                    if !m.matches(n.as_ref())
                        || Some(m.root) != t.root_id
                        || m.mount != old.mount.info().mount_id
                        || m.fingerprint != old.mount.fingerprint()
                        || !f.is_complete()
                        || f.nlink() != 1
                        || f.len != m.len
                        || f.compute_len() != m.len
                        || f.block_ids() != [id]
                        || n.is_expired()?
                        || !f.storage_policy.both_exists()
                        || f.storage_policy.ufs_mtime <= 0
                        || f.storage_policy.ttl_ms != old.mount.info().ttl_ms
                        || !b.is_final()
                        || b.len() != m.len
                        || !accepts_fill_storage(
                            old.mount.info().storage_type.unwrap_or_default(),
                            b.storage_type(),
                        )
                        || !matches!(d.get_locations(&f.blocks[0])?.as_slice(),[loc] if loc.worker_id==old.worker && loc.storage_type==b.storage_type())
                        || raw(&d, &format!("{}/{}", t.staging, m.attempt))?.is_full()
                    {
                        return Err(stale());
                    }
                    result = Publication::Published;
                }
            }
        }
        if t.deletion.is_some() || has_stages {
            drop(d);
            fs.sweep_verified(None, 64, now, |id| disk.get_block(id).is_none())?;
            return Ok(Publication::Unknown);
        }
        if result != Publication::Published
            && (old
                .inode
                .is_some_and(|id| d.store.get_inode(id, None).map_or(true, |n| n.is_some()))
                || old.block.is_some_and(|id| disk.get_block(id).is_some()))
        {
            return Err(stale());
        }
        let wm = fs.worker_manager.read();
        let w = wm.get_worker(old.worker).ok_or_else(stale)?;
        if !w.is_live()
            || w.worker_session_id != old.session
            || w.scheduled_bytes != 0
            || w.available != disk.available()
            || w.capacity != disk.capacity()
        {
            return Err(stale());
        }
        d.fills.as_mut().ok_or_else(stale)?.state = TrialState::Running;
        self.done = Some(result);
        Ok(result)
    }

    fn check_epoch(fs: &MasterFilesystem, d: &FsDir, epoch: Epoch, old: &Retired) -> FsResult<()> {
        if fs.fill_epoch(d)? != epoch
            || d.fills.as_ref().is_none_or(|t| {
                t.state != TrialState::Reconciling || t.attempts.generation() != old.generation
            })
        {
            return Err(stale());
        }
        MasterFilesystem::check_fill_mount(d, &old.mount)
    }
}
