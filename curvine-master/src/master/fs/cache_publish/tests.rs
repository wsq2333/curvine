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

use super::*;
use curvine_config::read_through::ReadPolicy;
use curvine_proto::ReadThroughMiss;
use curvine_runtime::runtime::RpcRuntime;
use curvine_storage_local::{Dataset, FileLayout, VfsDataset};

#[cfg(feature = "read-through-worker-test")]
#[path = "tests/worker_fill.rs"]
mod worker_fill;

fn setup() -> (MasterFilesystem, EligibleMount) {
    let fs = super::super::tests::test_fs_with_conf("fill", |_| {});
    setup_on(fs)
}
fn setup_on(fs: MasterFilesystem) -> (MasterFilesystem, EligibleMount) {
    setup_storage(fs, Some(StorageType::Ssd))
}
fn setup_storage(
    fs: MasterFilesystem,
    storage_type: Option<StorageType>,
) -> (MasterFilesystem, EligibleMount) {
    setup_mount(fs, storage_type, Default::default())
}
fn setup_mount(
    fs: MasterFilesystem,
    storage_type: Option<StorageType>,
    properties: std::collections::HashMap<String, String>,
) -> (MasterFilesystem, EligibleMount) {
    fs.mkdir("/cache", true).unwrap();
    let info = MountInfo {
        properties,
        mount_id: 9,
        cv_path: "/cache".into(),
        ufs_path: "s3://bucket/root".into(),
        provider: Some(Provider::Opendal),
        block_size: Some(16 << 20),
        replicas: Some(1),
        storage_type,
        auto_cache: true,
        ttl_action: TtlAction::Delete,
        ..Default::default()
    };
    let mount = ReadPolicy {
        enabled: true,
        immutable: true,
        direct_ufs: true,
    }
    .validate(&info, &fs.conf)
    .unwrap()
    .unwrap();
    fs.fs_dir.write().unprotected_store_mount(info).unwrap();
    fs.enable_fill_trial(mount.clone(), 1, Duration::from_secs(30))
        .unwrap();
    (fs, mount)
}

fn claim(fs: &MasterFilesystem, mount: &EligibleMount, id: u64) -> Attempt {
    claim_size(fs, mount, id, 42)
}
fn claim_size(fs: &MasterFilesystem, mount: &EligibleMount, id: u64, len: i64) -> Attempt {
    claim_in_session(fs, mount, id, len, "s")
}
fn claim_in_session(
    fs: &MasterFilesystem,
    mount: &EligibleMount,
    id: u64,
    len: i64,
    session: &str,
) -> Attempt {
    let (v, req) = read_request(fs, mount, id, len, 1, session);
    fs.claim_fill(&v, &req).unwrap()
}

fn read_request<'a>(
    fs: &MasterFilesystem,
    mount: &'a EligibleMount,
    id: u64,
    len: i64,
    worker: u32,
    session: &'a str,
) -> (ReadView<'a>, AcquireReadThroughRequest) {
    let generation = fs.fill_generation().unwrap();
    let term = fs.master_monitor.term();
    let v = ReadView {
        serving_term: Some(term),
        generation,
        mount,
        principal: Some("test"),
        target: "/cache/object",
        version: "\"v1\"",
        length: len,
        cached: false,
        worker,
        session,
    };
    let req = AcquireReadThroughRequest {
        request_id: id,
        path: v.target.into(),
        length: v.length,
        version: v.version.into(),
        miss: ReadThroughMiss {
            term,
            generation,
            mount_id: 9,
            fingerprint: mount.fingerprint().into(),
            block_size: mount.block_size(),
        },
    };
    (v, req)
}

#[test]
fn read_through_missing_target_and_remount_invalidate_owner() {
    let (fs, m) = setup();
    let a = claim(&fs, &m, 1);
    assert!(fs.free("/cache-other/object", false).is_err());
    assert_eq!(fs.fill_phase(&a).unwrap(), Phase::Claimed);
    assert!(fs.free("/cache/object", false).is_err());
    assert!(fs.fill_phase(&a).is_err());
    drop(a);
    let a = claim(&fs, &m, 2);
    assert!(fs.delete("/cache/object", false).is_err());
    assert!(fs.fill_phase(&a).is_err());
    drop(a);
    let a = claim(&fs, &m, 3);
    {
        let mut d = fs.fs_dir.write();
        d.unprotected_unmount(9).unwrap();
        d.unprotected_store_mount(m.info().clone()).unwrap();
    }
    assert!(fs.fill_phase(&a).is_err());
    drop(a);
    let a = claim(&fs, &m, 4);
    fs.master_monitor.set_term_for_test(42);
    fs.master_monitor.set_applied_term_for_test(42);
    assert!(fs.fill_phase(&a).is_err());
}

#[test]
fn read_through_stage_is_private_by_name_id_and_page() {
    let (fs, m) = setup();
    {
        let mut d = fs.fs_dir.write();
        let z = raw(&d, "/cache/z").unwrap();
        d.mkdir(z, MkdirOpts::with_create(false)).unwrap();
    }
    let a = claim(&fs, &m, 1);
    let id = fs.begin_stage(&a).unwrap();
    assert_eq!(fs.begin_stage(&a).unwrap(), id);
    let path = format!("/cache/{STAGING}/{}", a.id);
    assert!(!fs.exists(&path).unwrap());
    assert!(fs.file_status_by_id("/x", Some(id)).is_err());
    assert!(fs.file_status(&path).is_err());
    assert!(fs.delete(&path, false).is_err());
    assert!(!fs.release_writer(id, &a.id).unwrap());
    assert!(fs.create(a.object.target(), false).is_err());
    assert!(fs
        .resize_by_id("/x", Some(id), FileAllocOpts::with_truncate(1))
        .is_err());
    assert!(fs.link(path.clone(), "/cache/x".to_owned()).is_err());
    assert_eq!(fs.list_status("/cache").unwrap().len(), 1);
    assert!(fs
        .glob_status("/cache/.curvine-rt-stage/*")
        .unwrap()
        .is_empty());
    let page = fs
        .list_options("/cache", ListOptions::with_limit(1))
        .unwrap();
    assert_eq!(page.statuses[0].name, "z");
    assert!(!page.has_more);
    let mut dir = MkdirOpts::with_create(false);
    dir.x_attr.insert(MARK.into(), b"root-v1".to_vec());
    assert!(fs.mkdir_with_opts("/cache/fake", dir).is_err());
    assert!(fs.free("/cache", true).is_err());
    fs.fs_dir.write().fills = None;
    assert!(!fs.exists(path).unwrap());
    assert!(fs.file_status_by_id("/x", Some(id)).is_err());
}

#[test]
fn read_through_never_adopts_a_user_directory() {
    let (fs, m) = setup();
    fs.fs_dir.write().fills = None;
    let p = format!("/cache/{STAGING}");
    fs.mkdir(&p, false).unwrap();
    assert!(fs.enable_fill_trial(m, 1, Duration::from_secs(5)).is_err());
    assert!(fs.exists(p).unwrap());
}

#[test]
fn read_through_sweep_waits_for_exit_and_resumes_after_restart() {
    let (mut log, fs, m) = logged();
    worker(&fs);
    for id in 1..=3 {
        let a = claim(&fs, &m, id);
        fs.begin_stage(&a).unwrap();
        assert!(fs.abort_stage(&a).unwrap());
        assert!(!fs.abort_stage(&a).unwrap());
        if id == 1 {
            assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
        }
    }
    assert_eq!(fs.sweep_at(None, 64, 0).unwrap().waiting, 3);
    log.apply(&fs);
    let old = fs.retire_fill_trial(1, "s").unwrap();
    let mut recovered = fresh_log();
    let mut rec = old
        .recover_fill_trial(recovered.js(), &log.js().journal_loader())
        .unwrap();
    let fs = &rec.fs;
    worker(fs);
    let first = fs.sweep_at(None, 1, i64::MAX).unwrap();
    assert_eq!(first.waiting, 1);
    recovered.apply(fs);
    assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
    assert!(first.next.is_some());
    let mut cursor = first.next;
    for _ in 0..2 {
        cursor = fs.sweep_at(cursor, 64, i64::MAX).unwrap().next;
        recovered.apply(fs);
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
    }
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().removed, 0);
    let disk = VfsDataset::from_conf("sweep", &disk_conf(&log.dir)).unwrap();
    assert_eq!(rec.reconcile(&disk, i64::MAX).unwrap(), Publication::Stale);
    let a = claim(&rec.fs, &m, 4);
    rec.fs.begin_stage(&a).unwrap();
}

fn worker(fs: &MasterFilesystem) {
    worker_on(fs, 1)
}

fn worker_on(fs: &MasterFilesystem, worker_id: u32) {
    let mut w = WorkerInfo::new(
        WorkerAddress {
            worker_id,
            ..Default::default()
        },
        1,
    );
    w.worker_session_id = "s".into();
    w.capacity = 1 << 40;
    w.available = w.capacity;
    w.status = WorkerStatus::Live;
    if fs.conf.read_cache_reservation_enabled {
        w.prepare_read_cache_proof((
            fs.master_monitor.term(),
            fs.master_monitor
                .follower_readiness_snapshot()
                .leadership_epoch,
        ));
        assert!(w
            .confirm_read_cache_credit(Some(1), None, 0, 3000, || "unused".into())
            .is_none());
    }
    fs.add_test_worker(w);
}
fn allocate(fs: &MasterFilesystem, a: &Attempt) -> Receipt {
    fs.begin_stage(a).unwrap();
    let b = fs.allocate_stage_block(a).unwrap();
    assert_eq!(fs.allocate_stage_block(a).unwrap().id, b.id);
    Receipt {
        block: b.id,
        storage: b.storage_type,
        worker: a.worker,
        session: a.session.clone(),
        offset: 0,
        contiguous: a.object.length(),
        eof: true,
        closed: true,
        etag: a.object.etag().into(),
        ufs_mtime: 123,
    }
}
#[test]
fn read_through_seal_rejects_short_stale_or_unfinished_receipts() {
    let (fs, m) = setup();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    let r = allocate(&fs, &a);
    for bad in [
        Receipt {
            contiguous: 41,
            ..r.clone()
        },
        Receipt {
            eof: false,
            ..r.clone()
        },
        Receipt {
            closed: false,
            ..r.clone()
        },
        Receipt {
            etag: "old".into(),
            ..r.clone()
        },
        Receipt {
            session: "next".into(),
            ..r.clone()
        },
        Receipt {
            block: 0,
            ..r.clone()
        },
        Receipt {
            offset: 1,
            ..r.clone()
        },
    ] {
        assert!(fs.seal_stage(&a, bad).is_err());
    }
    fs.seal_stage(&a, r.clone()).unwrap();
    fs.seal_stage(&a, r).unwrap();
    assert!(!fs.exists(a.object.target()).unwrap());
    for _ in 0..2 {
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown)
    }
    let status = fs.file_status(a.object.target()).unwrap();
    assert_eq!(status.len, 42);
    assert!(status.storage_policy.both_exists());
    assert!(!status.x_attr.contains_key(MARK));
    assert!(!fs.abort_stage(&a).unwrap());
    fs.free(a.object.target(), false).unwrap();
    assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Stale);
}

#[test]
fn read_through_no_replace_and_free_before_publish() {
    for conflict in [false, true] {
        let (fs, m) = setup();
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let r = allocate(&fs, &a);
        fs.seal_stage(&a, r).unwrap();
        if conflict {
            // Inject a pre-existing winner below the public write fence.
            let winner = {
                let mut d = fs.fs_dir.write();
                let dst = raw(&d, a.object.target()).unwrap();
                let inp = d
                    .create_file(dst, CreateFileOpts::with_create(false))
                    .unwrap();
                d.file_status(&inp).unwrap()
            };
            assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Conflict);
            assert_eq!(fs.file_status(a.object.target()).unwrap().id, winner.id);
        } else {
            assert!(fs.free(a.object.target(), false).is_err());
            assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Stale);
            assert!(!fs.exists(a.object.target()).unwrap());
        }
    }
}

use crate::master::journal::{JournalEntry, JournalLoader};
fn journal_case(
    ignore: bool,
    verify: impl FnOnce(&MasterFilesystem, &Attempt, &JournalLoader, Vec<JournalEntry>, &VfsDataset),
) {
    Master::init_test_metrics();
    credit_case(ignore, false, verify)
}
fn credit_case(
    ignore: bool,
    enabled: bool,
    verify: impl FnOnce(&MasterFilesystem, &Attempt, &JournalLoader, Vec<JournalEntry>, &VfsDataset),
) {
    Master::init_test_metrics();
    let (mut conf, root) = JournalLoader::trial_conf("fill", ignore);
    conf.master.read_cache_reservation_enabled = enabled;
    conf.worker.dir_reserved = "0".into();
    conf.worker.data_dir = vec![format!("[SSD:64MB]{}", root.join("worker").display())];
    conf.worker.free_ratio = 0.0;
    {
        let js = JournalSystem::from_conf(&conf).unwrap();
        let fs = js.fs();
        fs.master_monitor.set_role_for_test(RoleState::Leader);
        fs.master_monitor.set_term_for_test(7);
        fs.master_monitor.set_applied_term_for_test(7);
        let (fs, m) = setup_on(fs);
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let mut r = allocate(&fs, &a);
        // Exercise the actual file layout and its startup scan. The harness
        // provides the stream and session instead of exposing a write RPC.
        {
            let mut disk = VfsDataset::from_conf("fill", &conf).unwrap();
            let mut block = fs.allocate_stage_block(&a).unwrap().block;
            block.len = r.contiguous;
            let writing = disk.open_block(&block).unwrap();
            assert!(!writing.is_final());
            let (_, dir) = disk.layout_for(&writing).unwrap();
            let path = FileLayout::block_path(&dir, &writing).unwrap();
            std::fs::write(&path, (0..42u8).collect::<Vec<_>>()).unwrap();
            std::fs::File::open(&path).unwrap().sync_all().unwrap();
            let closed = disk.finalize_block(&block).unwrap();
            assert!(closed.is_final());
            assert_eq!(closed.len(), r.contiguous);
            r.storage = closed.storage_type();
        }
        // Reopen the existing disk without formatting it.
        conf.format_worker = false;
        let disk = VfsDataset::from_conf("fill", &conf).unwrap();
        assert!(disk.get_readable_block(r.block).unwrap().is_final());
        fs.seal_stage(&a, r).unwrap();
        assert!(fs.new_cache_files.lock().files.is_empty());
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
        assert!(fs.new_cache_files.lock().files.is_empty());
        let entries = fs.fs_dir.read().take_entries();
        assert!(matches!(entries.last(), Some(JournalEntry::Rename(_))));
        verify(&fs, &a, &js.journal_loader(), entries, &disk);
        js.shutdown();
    }
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn read_through_ack_requires_exact_applied_rename() {
    for ignore in [true, false] {
        journal_case(ignore, |fs, a, loader, entries, _disk| {
            let mut other = entries.last().unwrap().clone();
            if let JournalEntry::Rename(e) = &mut other {
                e.op_id += 10
            }
            loader.apply_fill_batch(1, 7, true, vec![other]).unwrap();
            assert_eq!(fs.publish_stage(a).unwrap(), Publication::Unknown);
            loader
                .apply_fill_batch(2, 7, true, entries.clone())
                .unwrap();
            loader.apply_fill_batch(2, 7, true, entries).unwrap();
            if ignore {
                assert_eq!(fs.publish_stage(a).unwrap(), Publication::Unknown)
            } else {
                assert_eq!(fs.publish_stage(a).unwrap(), Publication::Published);
                assert_eq!(fs.publish_stage(a).unwrap(), Publication::AlreadyPublished);
            }
            assert!(fs.fs_dir.read().take_entries().is_empty());
        })
    }
}
#[test]
fn read_through_reopens_every_nonempty_log_cut() {
    use crate::master::meta::store::RocksInodeStore;
    journal_case(false, |fs, a, _, entries, disk| {
        let inode = fs.file_status(a.object.target()).unwrap().id;
        let (conf, root) = JournalLoader::trial_conf("fill-replay", false);
        {
            let recovery = JournalSystem::from_conf(&conf).unwrap();
            let reader = recovery.fs();
            let loader = recovery.journal_loader();
            let mut cuts = Vec::new();
            for (i, op) in entries.iter().enumerate() {
                let index = 1 + i as u64;
                loader
                    .apply_fill_batch(index, 7, false, vec![op.clone()])
                    .unwrap();
                let mut db = conf.db_conf();
                db.data_dir = reader
                    .fs_dir
                    .read()
                    .store
                    .create_checkpoint(index, inode)
                    .unwrap();
                let store = RocksInodeStore::new(db, false).unwrap();
                let visible = matches!(op, JournalEntry::Rename(_));
                assert_eq!(reader.exists(a.object.target()).unwrap(), visible);
                assert!(!reader.exists(format!("/cache/{STAGING}/{}", a.id)).unwrap());
                if let Some(n) = store.get_inode(inode).unwrap() {
                    let f = n.as_file_ref().unwrap();
                    assert_eq!(n.name(), if visible { "object" } else { &a.id });
                    assert_eq!(Marker::read(&n).unwrap().attempt, a.id);
                    if matches!(op, JournalEntry::CreateFile(_)) {
                        assert!(f.blocks.is_empty());
                        cuts.push(0)
                    }
                    if matches!(op, JournalEntry::AddBlock(_)) {
                        assert_eq!(f.blocks.len(), 1);
                        cuts.push(1)
                    }
                    if matches!(op, JournalEntry::CompleteFile(_) | JournalEntry::Rename(_)) {
                        assert!(f.is_complete());
                        assert_eq!(f.len, 42);
                        assert_eq!(f.storage_policy.ufs_mtime, 123);
                        assert_eq!(f.blocks.len(), 1);
                        assert_eq!(
                            reader
                                .fs_dir
                                .read()
                                .store
                                .get_file_locations_with_inline(f)
                                .unwrap()[&f.block_ids()[0]][0]
                                .worker_id,
                            1
                        );
                        let block = disk.get_readable_block(f.block_ids()[0]).unwrap();
                        assert!(block.is_final());
                        let (_, dir) = disk.layout_for(block).unwrap();
                        let path = FileLayout::block_path(&dir, block).unwrap();
                        assert_eq!(std::fs::read(path).unwrap(), (0..42u8).collect::<Vec<_>>());
                        cuts.push(if visible { 3 } else { 2 });
                    }
                }
            }
            assert_eq!(cuts, [0, 1, 2, 3]);
            // Replay UFS effects separately, as the journal consumer does.
            // A local read-only cache mount makes any accidental write observable.
            let origin = root.join("origin");
            std::fs::create_dir(&origin).unwrap();
            let sentinel = origin.join("object");
            std::fs::write(&sentinel, b"original source").unwrap();
            let info = MountOptions::builder()
                .write_type(WriteType::CacheMode)
                .access_mode(AccessMode::ReadOnly)
                .build()
                .to_info(9, "/cache", &format!("file://{}", origin.display()));
            recovery
                .mount_manager()
                .unprotected_add_mount(info)
                .unwrap();
            let rt = conf.journal.create_runtime();
            for entry in &entries {
                rt.block_on(loader.ufs_loader().apply_entry(entry)).unwrap();
                assert_eq!(std::fs::read(&sentinel).unwrap(), b"original source");
                assert_eq!(std::fs::read_dir(&origin).unwrap().count(), 1);
            }
            loader
                .apply_fill_batch(
                    entries.len() as u64 + 1,
                    7,
                    false,
                    vec![entries.last().unwrap().clone()],
                )
                .unwrap();
            assert_eq!(reader.file_status(a.object.target()).unwrap().id, inode);
            recovery.shutdown();
        }
        std::fs::remove_dir_all(root).unwrap();
    });
}

const MIB: i64 = 1 << 20;
fn balance(fs: &MasterFilesystem) -> i64 {
    fs.worker_manager
        .read()
        .get_worker(1)
        .unwrap()
        .scheduled_bytes
}

#[test]
fn read_through_credits_are_block_scoped_and_delete_requires_a_match() {
    for consumed in [0, 10, 16] {
        let (mut log, fs, m) = logged();
        worker(&fs);
        let a = claim_size(&fs, &m, 1, MIB);
        let r = allocate(&fs, &a);
        assert_eq!(balance(&fs), 16 * MIB);
        {
            let mut wm = fs.worker_manager.write();
            let w = wm.worker_map.workers.get_mut(&1).unwrap();
            let before = w.available;
            w.available -= consumed * MIB;
            w.reclaim_scheduled_from_heartbeat(before);
        }
        let mut opts = CreateFileOpts::with_create(false);
        opts.block_size = 16 * MIB;
        opts.replicas = 1;
        fs.create_with_opts("/unrelated", opts, OpenFlags::new_create())
            .unwrap();
        let other = fs
            .add_block(
                "/unrelated",
                None,
                ClientAddress::default(),
                vec![],
                vec![],
                0,
                None,
            )
            .unwrap();
        assert_eq!(balance(&fs), (32 - consumed) * MIB);
        for _ in 0..2 {
            fs.seal_stage(&a, r.clone()).unwrap()
        }
        let after = if consumed == 16 { 16 * MIB } else { 17 * MIB };
        assert_eq!(balance(&fs), after);
        fs.worker_manager.write().deleted_block(1, r.block);
        assert_eq!(balance(&fs), after);
        fs.abort_stage(&a).unwrap();
        drop(a);
        log.dispatch(&fs, r.block);
        fs.worker_manager.write().deleted_block(1, other.id);
        assert_eq!(balance(&fs), after);
        for _ in 0..2 {
            fs.worker_manager.write().deleted_block(1, r.block);
        }
        assert_eq!(balance(&fs), 16 * MIB);
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_blocks[&other.id]
                .1,
            16 * MIB
        );
    }
}

#[test]
fn read_through_abort_full_or_unsealed_never_refunds_before_delete() {
    for seal in [true, false] {
        let (mut log, fs, m) = logged();
        worker(&fs);
        let a = claim_size(&fs, &m, 1, m.block_size());
        let r = allocate(&fs, &a);
        if seal {
            fs.seal_stage(&a, r.clone()).unwrap()
        }
        assert!(fs.abort_stage(&a).unwrap());
        assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().waiting, 1);
        drop(a);
        log.dispatch(&fs, r.block);
        assert_eq!(balance(&fs), m.block_size());
        fs.worker_manager.write().deleted_block(1, r.block);
        assert_eq!(balance(&fs), 0);
    }
}

#[test]
fn read_through_allocation_does_not_transfer_to_a_new_session() {
    let (fs, m) = setup();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    fs.begin_stage(&a).unwrap();
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .available = 1;
    assert!(fs.allocate_stage_block(&a).is_err());
    assert_eq!(balance(&fs), 0);
    drop(a);
    let a = claim(&fs, &m, 2);
    fs.begin_stage(&a).unwrap();
    worker(&fs);
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "new".into();
    assert!(fs.allocate_stage_block(&a).is_err());
    assert_eq!(balance(&fs), 0);
}

fn beat(fs: &MasterFilesystem, seq: u64, ack: Option<&str>) -> Option<String> {
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .confirm_read_cache_credit(Some(seq), ack, seq, 3000, || format!("proof-{seq}"))
}
#[test]
fn read_through_optional_credit_follows_ack_and_is_revocable() {
    for (enabled, free) in [(false, false), (true, false), (true, true)] {
        credit_case(false, enabled, |fs, a, loader, entries, _disk| {
            assert_eq!(balance(fs), 42);
            assert!(beat(fs, 2, None).is_none());
            loader.apply_fill_batch(1, 7, true, entries).unwrap();
            assert_eq!(fs.publish_stage(a).unwrap(), Publication::Published);
            assert_eq!(fs.publish_stage(a).unwrap(), Publication::AlreadyPublished);
            assert_eq!(fs.new_cache_files.lock().files.len(), usize::from(enabled));
            let proof = beat(fs, 3, None);
            assert_eq!(proof.is_some(), enabled);
            if free {
                fs.free(a.object.target(), false).unwrap();
            }
            beat(fs, 2, proof.as_deref());
            assert_eq!(balance(fs), 42);
            beat(fs, 4, proof.as_deref());
            beat(fs, 5, proof.as_deref());
            assert_eq!(balance(fs), if enabled && !free { 0 } else { 42 });
        });
    }
}
#[test]
fn read_through_late_ack_cannot_enroll_replacement_worker() {
    credit_case(false, true, |fs, a, loader, entries, _disk| {
        loader.apply_fill_batch(1, 7, true, entries).unwrap();
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&1)
            .unwrap()
            .worker_session_id = "replacement".into();
        assert_eq!(fs.publish_stage(a).unwrap(), Publication::Stale);
        assert!(fs.new_cache_files.lock().files.is_empty());
        assert_eq!(balance(fs), 42);
    });
}

#[test]
fn read_through_uncertain_rename_freezes_the_trial() {
    for after in [false, true] {
        let fs = super::super::tests::test_fs_with_conf("uncertain", |c| c.journal.enable = true);
        let (fs, m) = setup_on(fs);
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let r = allocate(&fs, &a);
        fs.seal_stage(&a, r).unwrap();
        let journal = fs.fs_dir.read().journal_writer.clone();
        journal.take_entries();
        *journal.cut.lock() = Some(after);
        for _ in 0..2 {
            assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
        }
        assert_eq!(journal.take_entries().len(), usize::from(after));
        assert_eq!(fs.file_status(a.object.target()).unwrap().len, 42);
        assert!(fs.fill_generation().is_err());
        assert!(fs.sweep_stages(None, 1).is_err());
    }
}

#[test]
fn read_through_add_block_after_store_failure_keeps_bound_credit() {
    for after in [false, true] {
        let fs =
            super::super::tests::test_fs_with_conf("allocation-cut", |c| c.journal.enable = true);
        let (fs, m) = setup_on(fs);
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let inode = fs.begin_stage(&a).unwrap();
        let journal = fs.fs_dir.read().journal_writer.clone();
        journal.take_entries();
        *journal.cut.lock() = Some(after);
        assert!(fs.allocate_stage_block(&a).is_err());
        assert!(fs.allocate_stage_block(&a).is_err());
        assert_eq!(journal.take_entries().len(), usize::from(after));
        let n = fs
            .fs_dir
            .read()
            .store
            .get_inode(inode, None)
            .unwrap()
            .unwrap();
        let ids = n.as_file_ref().unwrap().block_ids();
        assert_eq!(ids.len(), 1);
        assert_eq!(balance(&fs), m.block_size());
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(1)
                .unwrap()
                .scheduled_blocks[&ids[0]]
                .1,
            m.block_size()
        );
        assert!(fs.fill_generation().is_err());
        assert!(!fs.exists(a.object.target()).unwrap());
    }
}

#[test]
fn read_through_free_races_publication_without_resurrection() {
    use std::sync::Barrier;
    let (mut log, fs, m) = logged();
    worker(&fs);
    for i in 1..=30 {
        let a = claim(&fs, &m, i);
        let r = allocate(&fs, &a);
        fs.seal_stage(&a, r.clone()).unwrap();
        let gate = Barrier::new(3);
        let path = a.object.target();
        std::thread::scope(|scope| {
            let publisher = scope.spawn(|| {
                gate.wait();
                fs.publish_stage(&a).unwrap()
            });
            let reader = scope.spawn(|| {
                gate.wait();
                if let Ok(s) = fs.file_status(path) {
                    assert_eq!(s.len, r.contiguous);
                    if s.storage_policy.cv_exists() {
                        assert!(s.storage_policy.both_exists());
                        assert_eq!(s.storage_policy.ufs_mtime, r.ufs_mtime);
                    } else {
                        assert!(s.storage_policy.ufs_exists());
                    }
                }
            });
            gate.wait();
            let freed = fs.free(path, false).is_ok();
            let result = publisher.join().unwrap();
            reader.join().unwrap();
            assert_eq!(
                result,
                if freed {
                    Publication::Unknown
                } else {
                    Publication::Stale
                }
            );
            assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Stale);
            if freed {
                // Free retains a UFS-only placeholder. A retry must not repopulate it.
                let status = fs.file_status(path).unwrap();
                assert!(!status.storage_policy.cv_exists());
                assert!(status.storage_policy.ufs_exists());
                fs.delete(path, false).unwrap();
            } else {
                assert!(!fs.exists(path).unwrap());
            }
        });
        drop(a);
        log.apply(&fs);
        if !fs
            .worker_manager
            .read()
            .block_map
            .deletion_pending(1, r.block)
        {
            log.dispatch(&fs, r.block);
        }
        fs.worker_manager.write().deleted_block(1, r.block);
        fs.sweep_at(None, 1, i64::MAX).unwrap();
        assert_eq!(balance(&fs), 0);
    }
}

#[test]
fn read_through_session_mount_and_epoch_fence_sealed_files() {
    for cut in 0..3 {
        let (fs, m) = setup();
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let r = allocate(&fs, &a);
        fs.seal_stage(&a, r).unwrap();
        match cut {
            0 => {
                let mut d = fs.fs_dir.write();
                d.unprotected_unmount(9).unwrap();
                d.unprotected_store_mount(m.info().clone()).unwrap();
            }
            1 => {
                fs.master_monitor.set_term_for_test(42);
                fs.master_monitor.set_applied_term_for_test(42);
            }
            _ => {
                fs.worker_manager
                    .write()
                    .worker_map
                    .workers
                    .get_mut(&1)
                    .unwrap()
                    .worker_session_id = "replaced".into()
            }
        }
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Stale);
        assert!(!fs.exists(a.object.target()).unwrap());
        assert_eq!(balance(&fs), 42);
    }
}

struct TrialLog {
    js: Option<JournalSystem>,
    dir: std::path::PathBuf,
}
impl Drop for TrialLog {
    fn drop(&mut self) {
        // Drop of JournalSystem alone leaves its background apply loop
        // holding RocksDB handles after the test directory is removed.
        if let Some(js) = self.js.take() {
            #[cfg(feature = "read-through-worker-test")]
            let loader = js.journal_loader();
            js.shutdown();
            #[cfg(feature = "read-through-worker-test")]
            loader.wait_for_trial_tasks();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
fn logged() -> (TrialLog, MasterFilesystem, EligibleMount) {
    logged_storage(Some(StorageType::Ssd))
}
fn logged_storage(storage: Option<StorageType>) -> (TrialLog, MasterFilesystem, EligibleMount) {
    logged_mount(storage, Default::default())
}
fn logged_mount(
    storage: Option<StorageType>,
    properties: std::collections::HashMap<String, String>,
) -> (TrialLog, MasterFilesystem, EligibleMount) {
    Master::init_test_metrics();
    let (conf, dir) = JournalLoader::trial_conf("stage-delete", false);
    let js = JournalSystem::from_conf(&conf).unwrap();
    let fs = js.fs();
    fs.master_monitor.set_role_for_test(RoleState::Leader);
    fs.master_monitor.set_term_for_test(7);
    fs.master_monitor.set_applied_term_for_test(7);
    let (fs, m) = setup_mount(fs, storage, properties);
    {
        let d = fs.fs_dir.read();
        d.journal_writer.log_mount(&d, m.info().clone()).unwrap();
    }
    (TrialLog { js: Some(js), dir }, fs, m)
}
impl TrialLog {
    fn js(&self) -> &JournalSystem {
        self.js.as_ref().unwrap()
    }
    fn apply_ops(&mut self, ops: Vec<JournalEntry>) {
        let loader = self.js().journal_loader();
        let next = loader.fill_commit_index().checked_add(1).unwrap();
        loader
            .apply_fill_batch(next, self.js().master_monitor().term(), true, ops)
            .unwrap();
    }
    fn apply(&mut self, fs: &MasterFilesystem) {
        let ops = fs.fs_dir.read().take_entries();
        if !ops.is_empty() {
            self.apply_ops(ops);
        }
    }
    fn dispatch(&mut self, fs: &MasterFilesystem, block: i64) {
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
        assert!(!fs
            .worker_manager
            .read()
            .block_map
            .deletion_pending(1, block));
        self.apply(fs);
        for _ in 0..2 {
            assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
            assert!(fs
                .worker_manager
                .read()
                .block_map
                .deletion_pending(1, block));
        }
    }
}

fn report_stage(
    fs: &MasterFilesystem,
    id: i64,
    full: bool,
    status: BlockReportStatus,
) -> BlockReportResult {
    report_on(fs, 1, id, full, status, 42)
}

fn report_on(
    fs: &MasterFilesystem,
    worker_id: u32,
    id: i64,
    full: bool,
    status: BlockReportStatus,
    len: i64,
) -> BlockReportResult {
    let blocks = vec![BlockReportInfo::new(id, status, StorageType::Ssd, len)];
    fs.block_report(
        BlockReportList {
            cluster_id: curvine_config::ClusterConf::default().cluster_id,
            worker_id,
            full_report: full,
            total_len: 1,
            report_id: if full { 5 } else { 0 },
            batch_index: full.then_some(0),
            blocks,
        },
        None,
    )
    .unwrap()
}

#[test]
fn read_through_delete_cuts_do_not_lose_identity_or_credit() {
    for cut in [None, Some(false), Some(true)] {
        let (mut log, fs, m) = logged();
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let r = allocate(&fs, &a);
        fs.seal_stage(&a, r.clone()).unwrap();
        drop(a);
        log.apply(&fs);
        let j = fs.fs_dir.read().journal_writer.clone();
        *j.cut.lock() = cut;
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).is_err(), cut.is_some());
        let ops = j.take_entries();
        assert_eq!(ops.len(), usize::from(cut != Some(false)));
        for full in [false, true] {
            let reply = report_stage(&fs, r.block, full, BlockReportStatus::Finalized);
            assert!(reply.delete_blocks.is_empty());
            assert!(reply.restart_full_report);
            assert_eq!(fs.full_report_completed_round(1), None);
        }
        assert!(fs.fs_dir.read().defers_stage_delete(r.block));
        fs.worker_manager.write().deleted_block(1, r.block);
        assert_eq!(balance(&fs), 42);
        if cut.is_some() {
            assert!(fs.fill_generation().is_err());
            continue;
        }
        let mut wrong = ops.clone();
        if let JournalEntry::Delete(e) = &mut wrong[0] {
            e.op_id += 1
        } else {
            panic!()
        }
        log.apply_ops(wrong);
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
        assert!(!fs
            .worker_manager
            .read()
            .block_map
            .deletion_pending(1, r.block));
        log.apply_ops(ops);
        fs.sweep_at(None, 1, i64::MAX).unwrap();
        assert_eq!(balance(&fs), 42);
        for _ in 0..2 {
            report_stage(&fs, r.block, false, BlockReportStatus::Deleted);
        }
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
        assert_eq!(balance(&fs), 0);
    }
}

#[test]
fn read_through_disabled_log_and_replaced_worker_never_dispatch() {
    let (fs, m) = setup();
    let a = claim(&fs, &m, 1);
    let inode = fs.begin_stage(&a).unwrap();
    drop(a);
    assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
    assert!(fs
        .fs_dir
        .read()
        .store
        .get_inode(inode, None)
        .unwrap()
        .is_some());

    let (mut log, fs, m) = logged();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    let r = allocate(&fs, &a);
    drop(a);
    fs.sweep_at(None, 1, i64::MAX).unwrap();
    log.apply(&fs);
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "new".into();
    assert!(fs.sweep_at(None, 1, i64::MAX).is_err());
    assert!(fs.fill_generation().is_err());
    assert!(!fs
        .worker_manager
        .read()
        .block_map
        .deletion_pending(1, r.block));
    assert_eq!(balance(&fs), m.block_size());
}

fn fresh_log() -> TrialLog {
    let (conf, dir) = JournalLoader::trial_conf("trial-recovery", false);
    let js = JournalSystem::from_conf(&conf).unwrap();
    let fs = js.fs();
    fs.master_monitor.set_role_for_test(RoleState::Leader);
    fs.master_monitor.set_term_for_test(8);
    fs.master_monitor.set_applied_term_for_test(8);
    TrialLog { js: Some(js), dir }
}

fn disk_conf(root: &std::path::Path) -> curvine_config::ClusterConf {
    let mut conf = curvine_config::ClusterConf::format();
    conf.worker.dir_reserved = "0".into();
    conf.worker.data_dir = vec![format!("[SSD:64MB]{}", root.join("worker").display())];
    conf.worker.free_ratio = 0.0;
    conf
}

fn write_disk(disk: &mut VfsDataset, block: &ExtendedBlock) -> StorageType {
    let writing = disk.open_block(block).unwrap();
    let (_, dir) = disk.layout_for(&writing).unwrap();
    let path = FileLayout::block_path(&dir, &writing).unwrap();
    std::fs::write(&path, vec![13u8; block.len as usize]).unwrap();
    std::fs::File::open(path).unwrap().sync_all().unwrap();
    let closed = disk.finalize_block(block).unwrap();
    assert_eq!(closed.len(), block.len);
    closed.storage_type()
}

#[test]
fn read_through_recovery_replays_then_reopens_admission() {
    for (delete, committed) in [(false, false), (false, true), (true, false), (true, true)] {
        let (mut source, fs, m) = logged();
        worker(&fs);
        let a = claim(&fs, &m, 1);
        let mut r = allocate(&fs, &a);
        let mut block = fs.allocate_stage_block(&a).unwrap().block;
        block.len = 42;
        let mut conf = disk_conf(&source.dir);
        {
            let mut disk = VfsDataset::from_conf("trial-recovery", &conf).unwrap();
            r.storage = write_disk(&mut disk, &block);
        }
        conf.format_worker = false;
        let mut disk = VfsDataset::from_conf("trial-recovery", &conf).unwrap();
        fs.seal_stage(&a, r.clone()).unwrap();
        let journal = fs.fs_dir.read().journal_writer.clone();
        *journal.cut.lock() = Some(committed);
        if delete {
            drop(a);
            assert!(fs.sweep_at(None, 1, i64::MAX).is_err());
        } else {
            assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
            assert!(fs.retire_fill_trial(1, "s").is_err());
            drop(a);
        }
        assert!(fs.fill_generation().is_err());
        let mut fresh = fresh_log();
        let retired = fs.retire_fill_trial(1, "s").unwrap();
        source.apply(&fs);
        let mut rec = retired
            .recover_fill_trial(fresh.js(), &source.js().journal_loader())
            .unwrap();
        assert!(rec.fs.fill_generation().is_err());
        assert!(rec.reconcile(&disk, i64::MAX).is_err());
        worker(&rec.fs);
        if committed && !delete {
            assert_eq!(
                rec.reconcile(&disk, i64::MAX).unwrap(),
                Publication::Published
            );
            let meta = disk.get_readable_block(r.block).unwrap();
            let (_, dir) = disk.layout_for(meta).unwrap();
            assert_eq!(
                std::fs::read(FileLayout::block_path(&dir, meta).unwrap()).unwrap(),
                vec![13u8; 42]
            );
            assert_eq!(rec.fs.file_status("/cache/object").unwrap().len, 42);
        } else {
            assert_eq!(
                rec.reconcile(&disk, i64::MAX).unwrap(),
                Publication::Unknown
            );
            fresh.apply(&rec.fs);
            if !committed {
                assert_eq!(
                    rec.reconcile(&disk, i64::MAX).unwrap(),
                    Publication::Unknown
                );
            }
            assert!(rec
                .fs
                .worker_manager
                .read()
                .block_map
                .deletion_pending(1, r.block));
            disk.remove_block(&block).unwrap();
            report_stage(&rec.fs, r.block, false, BlockReportStatus::Deleted);
            if !committed {
                assert_eq!(
                    rec.reconcile(&disk, i64::MAX).unwrap(),
                    Publication::Unknown
                );
            }
            assert_eq!(rec.reconcile(&disk, i64::MAX).unwrap(), Publication::Stale);
            assert!(!rec.fs.exists("/cache/object").unwrap());
        }
        assert_eq!(balance(&rec.fs), 0);
        let epoch = rec.fs.fill_generation().unwrap();
        assert!(epoch > 1);
        assert!(rec.reconcile(&disk, i64::MAX).is_ok());
        assert_eq!(rec.fs.fill_generation().unwrap(), epoch);
        if !rec.fs.exists("/cache/object").unwrap() {
            let next = claim(&rec.fs, &m, 2);
            let mut next_r = allocate(&rec.fs, &next);
            let mut b = rec.fs.allocate_stage_block(&next).unwrap().block;
            b.len = 42;
            next_r.storage = write_disk(&mut disk, &b);
            rec.fs.seal_stage(&next, next_r).unwrap();
            assert_eq!(rec.fs.publish_stage(&next).unwrap(), Publication::Unknown);
            fresh.apply(&rec.fs);
            assert_eq!(rec.fs.publish_stage(&next).unwrap(), Publication::Published);
        }
    }
}

#[test]
fn read_through_recovery_fences_interrupted_metadata_and_stale_sessions() {
    for after in [false, true] {
        for op in ["mkdir", "create", "allocate", "complete"] {
            let (mut source, fs, m) = logged();
            worker(&fs);
            let journal = fs.fs_dir.read().journal_writer.clone();
            if op == "create" {
                let bootstrap = claim(&fs, &m, 100);
                fs.begin_stage(&bootstrap).unwrap();
                drop(bootstrap);
            }
            let a = claim(&fs, &m, 1);
            match op {
                "mkdir" | "create" => {
                    *journal.cut.lock() = Some(after);
                    assert!(fs.begin_stage(&a).is_err());
                }
                "allocate" => {
                    fs.begin_stage(&a).unwrap();
                    *journal.cut.lock() = Some(after);
                    assert!(fs.allocate_stage_block(&a).is_err());
                }
                _ => {
                    let r = allocate(&fs, &a);
                    *journal.cut.lock() = Some(after);
                    assert!(fs.seal_stage(&a, r).is_err());
                }
            }
            assert!(fs.fill_generation().is_err());
            drop(a);
            let retired = fs.retire_fill_trial(1, "s").unwrap();
            source.apply(&fs);
            let mut fresh = fresh_log();
            let mut rec = retired
                .recover_fill_trial(fresh.js(), &source.js().journal_loader())
                .unwrap();
            let disk = VfsDataset::from_conf("empty", &disk_conf(&source.dir)).unwrap();
            worker(&rec.fs);
            rec.fs
                .worker_manager
                .write()
                .worker_map
                .workers
                .get_mut(&1)
                .unwrap()
                .worker_session_id = "late".into();
            assert!(rec.reconcile(&disk, i64::MAX).is_err());
            assert!(rec.fs.fill_generation().is_err());
            worker(&rec.fs);
            for _ in 0..10 {
                let outcome = rec.reconcile(&disk, i64::MAX).unwrap();
                if outcome != Publication::Unknown {
                    break;
                }
                fresh.apply(&rec.fs);
                let pending = rec
                    .fs
                    .fs_dir
                    .read()
                    .fills
                    .as_ref()
                    .unwrap()
                    .deletion
                    .as_ref()
                    .and_then(|p| p.replica.clone().filter(|_| p.dispatched));
                if let Some((block, _, _)) = pending {
                    assert!(disk.get_block(block).is_none());
                    report_stage(&rec.fs, block, false, BlockReportStatus::Deleted);
                }
            }
            assert!(rec.fs.fill_generation().unwrap() > 1);
            assert!(!rec.fs.exists("/cache/object").unwrap());
            assert_eq!(balance(&rec.fs), 0);
            claim(&rec.fs, &m, 2);
        }
    }
}

#[test]
fn read_through_recovery_ignores_uncommitted_tail_and_fences_old_term() {
    let (mut source, fs, m) = logged();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    let r = allocate(&fs, &a);
    fs.seal_stage(&a, r).unwrap();
    source.apply(&fs);
    assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
    assert!(fs.exists("/cache/object").unwrap());
    drop(a);
    fs.fs_dir
        .write()
        .check_fill_deadline(Instant::now() + Duration::from_secs(31));
    assert!(fs.fill_generation().is_err());
    let old = fs.retire_fill_trial(1, "s").unwrap();
    let dst = fresh_log();
    let mut rec = old
        .recover_fill_trial(dst.js(), &source.js().journal_loader())
        .unwrap();
    assert!(!rec.fs.exists("/cache/object").unwrap());
    worker(&rec.fs);
    let disk = VfsDataset::from_conf("lost", &disk_conf(&source.dir)).unwrap();
    rec.fs.master_monitor.set_term_for_test(9);
    rec.fs.master_monitor.set_applied_term_for_test(9);
    assert!(rec.reconcile(&disk, i64::MAX).is_err());
    assert!(rec.fs.fill_generation().is_err());
}

#[test]
fn read_through_recovery_needs_this_round_to_prune_successfully() {
    let (mut source, fs, m) = logged();
    worker(&fs);
    source.apply(&fs);
    let dst = fresh_log();
    let mut rec = fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(dst.js(), &source.js().journal_loader())
        .unwrap();
    let disk = VfsDataset::from_conf("empty", &disk_conf(&source.dir)).unwrap();
    worker(&rec.fs);
    let block = InodeId::create_block_id(999, 1).unwrap();
    {
        let mut d = rec.fs.fs_dir.write();
        d.add_block_location(block, BlockLocation::with_id(1))
            .unwrap();
        d.fills.as_mut().unwrap().fail_location_write = true;
    }
    let locations = || rec.fs.fs_dir.read().get_worker_block_ids(1).unwrap();
    assert_eq!(locations(), vec![block]);
    let failure = rec.reconcile(&disk, i64::MAX).unwrap_err();
    assert!(failure
        .to_string()
        .contains("injected recovery location write failure"));
    assert!(rec.fs.fill_generation().is_err());
    assert_eq!(
        rec.fs.fs_dir.read().get_worker_block_ids(1).unwrap(),
        vec![block]
    );
    assert!(rec.fs.full_block_reconciles.lock().is_empty());

    // Invalidation between classification and prune must not count as an
    // empty success, even if block_report acknowledges the batch.
    let other = rec.fs.clone();
    let (release, gate) = mpsc::channel();
    *other.block_report_apply_gate.lock() = Some(gate);
    let invalidate = std::thread::spawn(move || {
        let limit = Instant::now() + Duration::from_secs(4);
        while other.block_report_apply_gate.lock().is_some() {
            assert!(Instant::now() < limit);
            std::thread::yield_now();
        }
        other.invalidate_full_block_reconcile(1);
        release.send(()).unwrap();
    });
    assert!(rec.reconcile(&disk, i64::MAX).is_err());
    invalidate.join().unwrap();
    assert!(rec.fs.fill_generation().is_err());
    assert_eq!(
        rec.fs.fs_dir.read().get_worker_block_ids(1).unwrap(),
        vec![block]
    );
    assert_eq!(rec.reconcile(&disk, i64::MAX).unwrap(), Publication::Stale);
    assert!(rec
        .fs
        .fs_dir
        .read()
        .get_worker_block_ids(1)
        .unwrap()
        .is_empty());
    claim(&rec.fs, &m, 1);
}

fn wait_for_report_pause(gate: &Mutex<Option<mpsc::Receiver<()>>>) {
    let deadline = Instant::now() + Duration::from_secs(4);
    while gate.lock().is_some() {
        assert!(
            Instant::now() < deadline,
            "report did not reach the barrier"
        );
        std::thread::yield_now();
    }
}

#[test]
fn read_through_recovery_cannot_restore_a_deleted_location() {
    for order in ["delete", "restart", "apply-first"] {
        let (mut source, fs, mount) = logged();
        worker(&fs);
        let a = claim(&fs, &mount, 1);
        let mut receipt = allocate(&fs, &a);
        let mut block = fs.allocate_stage_block(&a).unwrap().block;
        block.len = receipt.contiguous;
        let mut disk = VfsDataset::from_conf("inventory", &disk_conf(&source.dir)).unwrap();
        receipt.storage = write_disk(&mut disk, &block);
        fs.seal_stage(&a, receipt).unwrap();
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
        source.apply(&fs);
        drop(a);
        let fresh = fresh_log();
        let mut rec = fs
            .retire_fill_trial(1, "s")
            .unwrap()
            .recover_fill_trial(fresh.js(), &source.js().journal_loader())
            .unwrap();
        worker(&rec.fs);
        // A stale inventory must not schedule a deletion for this orphan either.
        let orphan = InodeId::create_block_id(999, 1).unwrap();
        write_disk(
            &mut disk,
            &ExtendedBlock {
                id: orphan,
                ..block.clone()
            },
        );
        let unrelated = InodeId::create_block_id(998, 1).unwrap();
        let x = block.id;
        let other = fresh.js().fs();
        let view = rec.fs.clone();
        let inode = || {
            raw(&view.fs_dir.read(), "/cache/object")
                .unwrap()
                .get_last_inode()
                .unwrap()
                .id()
        };
        let original = inode();
        if order == "apply-first" {
            disk.remove_block(&ExtendedBlock {
                id: orphan,
                ..block.clone()
            })
            .unwrap();
            let (release, gate) = mpsc::channel();
            *other.reconcile_prune_gate.lock() = Some(gate);
            let report = std::thread::spawn(move || {
                wait_for_report_pause(&other.reconcile_prune_gate);
                assert!(other.recovery_reports.get().unwrap().try_read().is_none());
                release.send(()).unwrap();
                report_stage(&other, x, false, BlockReportStatus::Deleted);
            });
            assert_eq!(
                rec.reconcile(&disk, i64::MAX).unwrap(),
                Publication::Published
            );
            report.join().unwrap();
            let d = rec.fs.fs_dir.read();
            assert!(d.get_block_locations(x).unwrap().is_empty());
            assert!(d.get_worker_block_ids(1).unwrap().is_empty());
            continue;
        }
        let (release, gate) = mpsc::channel();
        *other.block_report_apply_gate.lock() = Some(gate);
        let report = std::thread::spawn(move || {
            wait_for_report_pause(&other.block_report_apply_gate);
            if order == "restart" {
                other.reset_full_block_report(1);
                other
                    .worker_manager
                    .write()
                    .worker_map
                    .workers
                    .get_mut(&1)
                    .unwrap()
                    .worker_session_id = "next".into();
            }
            report_stage(&other, x, false, BlockReportStatus::Deleted);
            let d = other.fs_dir.read();
            assert!(d.get_block_locations(x).unwrap().is_empty());
            d.add_block_location(unrelated, BlockLocation::with_id(1))
                .unwrap();
            other.worker_manager.write().quarantine_block(1, x);
            let before = balance(&other);
            drop(d);
            release.send(()).unwrap();
            before
        });
        let outcome = rec.reconcile(&disk, i64::MAX);
        let before = report.join().unwrap();
        assert!(outcome.is_err());
        assert!(rec.fs.fill_generation().is_err());
        assert_eq!(rec.fs.full_report_completed_round(1), None);
        assert!(rec.fs.full_block_reconciles.lock().is_empty());
        assert_eq!(inode(), original);
        assert_eq!(balance(&rec.fs), before);
        let d = rec.fs.fs_dir.read();
        assert!(d.get_block_locations(x).unwrap().is_empty());
        assert_eq!(d.get_worker_block_ids(1).unwrap(), vec![unrelated]);
        let wm = rec.fs.worker_manager.read();
        assert_eq!(wm.quarantined_workers(x), vec![1]);
        assert!(!wm.block_map.deletion_pending(1, orphan));
    }
}

#[test]
fn read_through_recovery_yields_to_reports_and_preserves_successor() {
    let (mut source, fs, _) = logged();
    worker(&fs);
    source.apply(&fs);
    let fresh = fresh_log();
    let mut rec = fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(fresh.js(), &source.js().journal_loader())
        .unwrap();
    worker(&rec.fs);
    let disk = VfsDataset::from_conf("busy", &disk_conf(&source.dir)).unwrap();
    let x = InodeId::create_block_id(999, 1).unwrap();
    // An external report already owns the shared guard at the start of a scan.
    let other = rec.fs.clone();
    let (release, gate) = mpsc::channel();
    *other.block_report_apply_gate.lock() = Some(gate);
    let report = std::thread::spawn(move || {
        report_stage(&other, x, false, BlockReportStatus::Deleted);
    });
    wait_for_report_pause(&rec.fs.block_report_apply_gate);
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    assert!(rec.fs.full_block_reconciles.lock().is_empty());
    release.send(()).unwrap();
    report.join().unwrap();

    // Model a queued successor that took over during enumeration.
    let other = rec.fs.clone();
    let (release, gate) = mpsc::channel();
    *other.block_report_apply_gate.lock() = Some(gate);
    let successor = std::thread::spawn(move || {
        wait_for_report_pause(&other.block_report_apply_gate);
        let mut jobs = other.full_block_reconciles.lock();
        let job = jobs.get_mut(&1).unwrap();
        assert_eq!(job.generation, 0);
        job.generation = 1;
        job.running = true;
        drop(jobs);
        release.send(()).unwrap();
    });
    assert!(rec.reconcile(&disk, i64::MAX).is_err());
    successor.join().unwrap();
    assert_eq!(
        rec.fs
            .full_block_reconciles
            .lock()
            .remove(&1)
            .unwrap()
            .generation,
        1
    );
    assert_eq!(rec.reconcile(&disk, i64::MAX).unwrap(), Publication::Stale);
    assert!(rec.fs.fill_generation().is_ok());
}

#[test]
fn read_through_recovery_resumes_after_another_restart_at_delete_commit() {
    let (mut source, fs, m) = logged();
    worker(&fs);
    source.apply(&fs);
    for id in 1..=2 {
        let a = claim(&fs, &m, id);
        fs.begin_stage(&a).unwrap();
        source.apply(&fs);
    }
    assert_eq!(source.js().journal_loader().fill_commit_index(), 3);
    let mut first = fresh_log();
    let mut rec = fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(first.js(), &source.js().journal_loader())
        .unwrap();
    worker(&rec.fs);
    let disk = VfsDataset::from_conf("restart", &disk_conf(&source.dir)).unwrap();
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    first.apply(&rec.fs);
    assert_eq!(first.js().journal_loader().fill_commit_index(), 4);
    let mut second = fresh_log();
    let mut next = rec
        .fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(second.js(), &first.js().journal_loader())
        .unwrap();
    worker(&next.fs);
    assert_eq!(
        next.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    second.apply(&next.fs);
    assert_eq!(second.js().journal_loader().fill_commit_index(), 5);
    assert_eq!(
        next.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    for _ in 0..2 {
        assert_eq!(next.reconcile(&disk, i64::MAX).unwrap(), Publication::Stale);
        assert_eq!(next.fs.fill_generation().unwrap(), 3);
        assert!(next.fs.fs_dir.read().take_entries().is_empty());
        assert_eq!(balance(&next.fs), 0);
    }
    claim(&next.fs, &m, 3);
}

#[test]
fn read_through_recovery_preserves_new_winner() {
    let (mut source, fs, m) = logged();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    fs.begin_stage(&a).unwrap();
    let winner = {
        let mut d = fs.fs_dir.write();
        let path = raw(&d, a.object.target()).unwrap();
        d.create_file(path, CreateFileOpts::with_create(false))
            .unwrap()
            .get_last_inode()
            .unwrap()
            .id()
    };
    drop(a);
    source.apply(&fs);
    let mut dst = fresh_log();
    let mut rec = fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(dst.js(), &source.js().journal_loader())
        .unwrap();
    worker(&rec.fs);
    let disk = VfsDataset::from_conf("winner", &disk_conf(&source.dir)).unwrap();
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    dst.apply(&rec.fs);
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Conflict
    );
    assert_eq!(rec.fs.file_status("/cache/object").unwrap().id, winner);
}

#[test]
fn read_through_admission_reclaims_slots_and_keeps_bounded_replay() {
    use curvine_proto::ReadThroughOutcome as Outcome;
    let (fs, m) = setup();
    let epoch = fs.fill_epoch(&fs.fs_dir.read()).unwrap();
    let mut v = ReadView {
        serving_term: Some(epoch.term),
        generation: 1,
        mount: &m,
        principal: Some("one"),
        target: "/cache/a",
        version: "\"v1\"",
        length: 42,
        cached: false,
        worker: 1,
        session: "s",
    };
    let mut r = AcquireReadThroughRequest {
        request_id: 1,
        path: v.target.into(),
        length: v.length,
        version: v.version.into(),
        miss: ReadThroughMiss {
            term: epoch.term,
            generation: 1,
            mount_id: 9,
            fingerprint: m.fingerprint().into(),
            block_size: m.block_size(),
        },
    };
    let now = Instant::now();
    let ttl = Duration::from_secs(30);
    // Drive the real admission budget with a controlled clock, independent
    // of the cap on staged files. No throughput claim is made here.
    let mut burst = Attempts::new(epoch, 1, REPLAY_LIMIT, ttl).unwrap();
    for id in 1..=30_000 {
        r.request_id = id;
        let at = now + Duration::from_millis(id - 1);
        drop(burst.acquire(at, &v, &r, 1).unwrap());
    }
    r.request_id = 1;
    assert_eq!(
        burst
            .acquire(now + ttl - Duration::from_nanos(1), &v, &r, 1)
            .err(),
        Some(Outcome::RtStale)
    );
    // Looking up the oldest record cannot promote it past the next expiry.
    drop(burst.acquire(now + ttl, &v, &r, 1).unwrap());
    r.request_id = 2;
    assert_eq!(
        burst.acquire(now + ttl, &v, &r, 1).err(),
        Some(Outcome::RtStale)
    );
    drop(
        burst
            .acquire(now + ttl + Duration::from_millis(1), &v, &r, 1)
            .unwrap(),
    );

    const LIMIT: usize = 4;
    r.request_id = 1;
    let mut a = Attempts::new(epoch, 1, LIMIT, ttl).unwrap();
    let owner = a.acquire(now, &v, &r, 1).unwrap();
    v.target = "/cache/b";
    r.path = v.target.into();
    r.request_id = 2;
    for _ in 0..2000 {
        assert_eq!(a.acquire(now, &v, &r, 1).err(), Some(Outcome::RtBusy));
    }
    drop(owner);
    for id in 2..LIMIT as u64 {
        r.request_id = id;
        drop(a.acquire(now, &v, &r, 1).unwrap());
    }
    r.request_id = 1;
    assert_eq!(
        a.acquire(now + ttl / 2, &v, &r, 1).err(),
        Some(Outcome::RtStale)
    );
    v.principal = Some("two");
    drop(a.acquire(now + ttl / 2, &v, &r, 1).unwrap());
    r.request_id = 2000;
    assert_eq!(
        a.acquire(now + ttl / 2, &v, &r, 1).err(),
        Some(Outcome::RtBusy)
    );
    v.principal = Some("one");
    r.request_id = 1;
    drop(a.acquire(now + ttl, &v, &r, 1).unwrap());
    v.principal = Some("two");
    assert_eq!(
        a.acquire(now + ttl, &v, &r, 1).err(),
        Some(Outcome::RtStale)
    );
}

#[test]
fn read_through_replay_budget_does_not_expand_the_stage_limit() {
    let (fs, m) = setup();
    let a = claim(&fs, &m, 1);
    {
        let mut d = fs.fs_dir.write();
        let writers = &mut d.trial().unwrap().writers;
        for inode in 1..=1_024 {
            writers.insert(
                -inode,
                StageWriter {
                    attempt: inode.to_string(),
                    worker: a.worker,
                    session: a.session.clone(),
                    lease: Weak::new(),
                },
            );
        }
    }
    assert!(fs.begin_stage(&a).is_err());
    assert_eq!(fs.fill_phase(&a).unwrap(), Phase::Claimed);
    fs.fs_dir.write().trial().unwrap().writers.remove(&-1);
    fs.begin_stage(&a).unwrap();
}

#[test]
fn read_through_sweep_reaps_only_the_stopped_writer() {
    let (mut log, fs, m) = logged();
    worker(&fs);
    let first = claim(&fs, &m, 1);
    let old = fs.begin_stage(&first).unwrap();
    drop(first);
    let live = claim(&fs, &m, 2);
    let current = fs.begin_stage(&live).unwrap();
    fs.sweep_at(None, 64, i64::MAX).unwrap();
    log.apply(&fs);
    assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
    assert!(fs
        .fs_dir
        .read()
        .store
        .get_inode(old, None)
        .unwrap()
        .is_none());
    assert_eq!(fs.begin_stage(&live).unwrap(), current);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().waiting, 1);
    drop(live);
    fs.fs_dir
        .write()
        .fills
        .as_mut()
        .unwrap()
        .writers
        .remove(&current);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().waiting, 1);
    assert!(fs
        .fs_dir
        .read()
        .store
        .get_inode(current, None)
        .unwrap()
        .is_some());
}

#[test]
fn read_through_sweep_cursor_and_delete_do_not_displace_a_publication() {
    let (mut log, fs, m) = logged();
    worker(&fs);
    for id in 1..=65 {
        let a = claim(&fs, &m, id);
        fs.begin_stage(&a).unwrap();
        drop(a);
        if id % 10 == 0 {
            log.apply(&fs);
        }
    }
    let first = fs.sweep_at(None, usize::MAX, 0).unwrap();
    assert_eq!(first.waiting, 64);
    assert!(first.next.is_some());
    assert_eq!(fs.sweep_at(first.next, 64, 0).unwrap().waiting, 1);
    let live = claim(&fs, &m, 66);
    let receipt = allocate(&fs, &live);
    fs.seal_stage(&live, receipt).unwrap();
    fs.sweep_at(None, 64, i64::MAX).unwrap();
    assert_eq!(fs.publish_stage(&live).unwrap(), Publication::Unknown);
    assert!(!fs.exists(live.object.target()).unwrap());
    log.apply(&fs);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().removed, 1);
    assert_eq!(fs.publish_stage(&live).unwrap(), Publication::Unknown);
    assert!(fs.exists(live.object.target()).unwrap());
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().removed, 0);
    log.apply(&fs);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().waiting, 1);
    assert!(fs.fs_dir.read().take_entries().is_empty());
    assert_eq!(fs.publish_stage(&live).unwrap(), Publication::Published);
    assert_eq!(balance(&fs), 42);
}

#[test]
fn read_through_dispatched_delete_and_publication_ack_are_independent() {
    // Old delete ACK before rename apply, after apply, or after confirmation.
    for ack in 0..3 {
        let (mut log, fs, m) = logged();
        worker(&fs);
        let a = claim_size(&fs, &m, 1, MIB);
        let mut old = allocate(&fs, &a);
        let mut disk = VfsDataset::from_conf("delayed-ack", &disk_conf(&log.dir)).unwrap();
        let mut old_block = fs.allocate_stage_block(&a).unwrap().block;
        old_block.len = old.contiguous;
        old.storage = write_disk(&mut disk, &old_block);
        fs.seal_stage(&a, old.clone()).unwrap();
        drop(a);
        let b = claim_size(&fs, &m, 2, 16 * MIB);
        let new = allocate(&fs, &b);
        let mut block = fs.allocate_stage_block(&b).unwrap().block;
        block.len = new.contiguous;
        let mut receipt = new.clone();
        receipt.storage = write_disk(&mut disk, &block);
        fs.seal_stage(&b, receipt.clone()).unwrap();
        assert_eq!(balance(&fs), 17 * MIB);
        // The active writer may sort before the old one.
        fs.sweep_at(None, 64, i64::MAX).unwrap();
        assert!(fs.fs_dir.read().defers_stage_delete(old.block));
        assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
        assert!(!fs.exists(b.object.target()).unwrap());
        log.apply(&fs);
        // Journal apply alone is not enough. Register the delete first.
        assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
        assert!(!fs.exists(b.object.target()).unwrap());
        let sweep = || fs.sweep_at(None, 1, i64::MAX).unwrap();
        for _ in 0..2 {
            assert_eq!(sweep().waiting, 1);
            assert!(fs
                .worker_manager
                .read()
                .block_map
                .deletion_pending(1, old.block));
        }
        fs.worker_manager.write().deleted_block(1, new.block);
        assert_eq!(balance(&fs), 17 * MIB);
        assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
        assert!(fs.exists(b.object.target()).unwrap());
        assert_eq!(sweep().waiting, 1);
        let mut deleted = || {
            disk.remove_block(&old_block).unwrap();
            assert!(disk.get_block(old.block).is_none());
            for _ in 0..2 {
                report_stage(&fs, old.block, false, BlockReportStatus::Deleted);
            }
            assert_eq!(sweep().removed, 1);
            assert_eq!(sweep().removed, 0);
            assert_eq!(balance(&fs), 16 * MIB);
            assert!(!fs
                .worker_manager
                .read()
                .block_map
                .deletion_pending(1, old.block));
        };
        if ack == 0 {
            deleted();
        }
        log.apply(&fs);
        if ack == 1 {
            deleted();
        }
        assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Published);
        if ack == 2 {
            assert_eq!(balance(&fs), 17 * MIB);
            deleted();
        }
        assert_eq!(fs.publish_stage(&b).unwrap(), Publication::AlreadyPublished);
        let d = fs.fs_dir.read();
        let path = raw(&d, b.object.target()).unwrap();
        let inode = path.get_last_inode().unwrap();
        let file = inode.as_file_ref().unwrap();
        assert_eq!(file.block_ids(), [new.block]);
        let locs = d.get_locations(&file.blocks[0]).unwrap();
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].worker_id, 1);
        assert_eq!(locs[0].storage_type, receipt.storage);
        drop(path);
        drop(d);
        let meta = disk.get_readable_block(new.block).unwrap();
        let (_, dir) = disk.layout_for(meta).unwrap();
        assert_eq!(
            std::fs::read(FileLayout::block_path(&dir, meta).unwrap()).unwrap(),
            vec![13; block.len as usize]
        );
    }
}

#[test]
fn read_through_dispatched_delete_cannot_cross_worker_sessions() {
    let (mut log, fs, m) = logged();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    let old = allocate(&fs, &a);
    drop(a);
    log.dispatch(&fs, old.block);
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "restart".into();
    assert!(fs.sweep_at(None, 1, i64::MAX).is_err());
    assert!(fs.fill_generation().is_err());
    assert_eq!(balance(&fs), m.block_size());
}

#[test]
fn read_through_publication_cannot_reuse_a_delete_from_another_session() {
    let (mut log, fs, m) = logged();
    worker(&fs);
    let a = claim(&fs, &m, 1);
    let old = allocate(&fs, &a);
    drop(a);
    log.dispatch(&fs, old.block);
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "next".into();
    // Claim in the new session so the live-writer check passes. Do not
    // sweep first: publish must independently notice the old delete.
    let b = claim_in_session(&fs, &m, 2, 42, "next");
    let new = allocate(&fs, &b);
    fs.seal_stage(&b, new).unwrap();
    log.apply(&fs);
    let before = balance(&fs);
    assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
    assert!(!fs.exists(b.object.target()).unwrap());
    assert!(fs.fill_generation().is_err());
    assert_eq!(balance(&fs), before);
    let d = fs.fs_dir.read();
    assert!(d.take_entries().is_empty());
    let pending = d.fills.as_ref().unwrap().deletion.as_ref().unwrap();
    assert!(pending.dispatched);
    assert_eq!(pending.replica, Some((old.block, 1, "s".into())));
    assert!(fs
        .worker_manager
        .read()
        .block_map
        .deletion_pending(1, old.block));
}

#[test]
fn read_through_publication_survives_restart_with_an_older_delete_pending() {
    let (mut source, fs, m) = logged();
    worker(&fs);
    let mut disk = VfsDataset::from_conf("restart-delete", &disk_conf(&source.dir)).unwrap();
    let mut seal = |attempt: &Attempt| {
        let mut receipt = allocate(&fs, attempt);
        let mut block = fs.allocate_stage_block(attempt).unwrap().block;
        block.len = receipt.contiguous;
        receipt.storage = write_disk(&mut disk, &block);
        fs.seal_stage(attempt, receipt).unwrap();
        block
    };
    let a = claim_size(&fs, &m, 1, MIB);
    let old = seal(&a);
    drop(a);
    source.dispatch(&fs, old.id);
    let b = claim_size(&fs, &m, 2, 16 * MIB);
    let new = seal(&b);
    assert_ne!(old.id, new.id);
    assert_eq!(balance(&fs), 17 * MIB);
    assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
    source.apply(&fs);
    // Crash after the rename commits, before either acknowledgement.
    let target = b.object.target().to_owned();
    let inode = raw(&fs.fs_dir.read(), &target)
        .unwrap()
        .get_last_inode()
        .unwrap()
        .id();
    drop(b);
    let fresh = fresh_log();
    let mut rec = fs
        .retire_fill_trial(1, "s")
        .unwrap()
        .recover_fill_trial(fresh.js(), &source.js().journal_loader())
        .unwrap();
    worker(&rec.fs);
    assert_eq!(
        rec.reconcile(&disk, i64::MAX).unwrap(),
        Publication::Unknown
    );
    assert!(rec.fs.fill_generation().is_err());
    let pending = |id| {
        fresh
            .js()
            .fs()
            .worker_manager
            .read()
            .block_map
            .deletion_pending(1, id)
    };
    assert!(pending(old.id));
    assert!(!pending(new.id));
    disk.remove_block(&old).unwrap();
    assert!(disk.get_block(old.id).is_none());
    report_stage(&rec.fs, old.id, false, BlockReportStatus::Deleted);
    let settled = balance(&rec.fs);
    report_stage(&rec.fs, old.id, false, BlockReportStatus::Deleted);
    assert_eq!(balance(&rec.fs), settled);
    for _ in 0..2 {
        assert_eq!(
            rec.reconcile(&disk, i64::MAX).unwrap(),
            Publication::Published
        );
        assert!(!pending(old.id) && !pending(new.id));
        assert_eq!(balance(&rec.fs), 0);
    }
    let d = rec.fs.fs_dir.read();
    let trial = d.fills.as_ref().unwrap();
    assert!(trial.deletion.is_none());
    assert_eq!(
        raw(&d, &trial.staging)
            .unwrap()
            .get_last_inode()
            .unwrap()
            .as_dir_ref()
            .unwrap()
            .children_len(),
        0
    );
    let path = raw(&d, &target).unwrap();
    let n = path.get_last_inode().unwrap();
    assert_eq!(n.id(), inode);
    let file = n.as_file_ref().unwrap();
    assert_eq!(file.block_ids(), [new.id]);
    assert_eq!(d.get_worker_block_ids(1).unwrap(), vec![new.id]);
    let meta = disk.get_readable_block(new.id).unwrap();
    assert!(meta.is_final());
    let locations = d.get_locations(&file.blocks[0]).unwrap();
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].worker_id, 1);
    assert_eq!(locations[0].storage_type, meta.storage_type());
    assert!(d.take_entries().is_empty());
    drop(path);
    drop(d);
    let (_, dir) = disk.layout_for(meta).unwrap();
    assert_eq!(
        std::fs::read(FileLayout::block_path(&dir, meta).unwrap()).unwrap(),
        vec![13; 16 * MIB as usize]
    );
    assert!(rec.fs.fill_generation().is_ok());
}

#[test]
fn read_through_local_media_requires_a_final_device() {
    use StorageType::*;
    for requested in [Disk, Ssd, Hdd, Mem, SpdkDisk, Ufs] {
        for actual in [Disk, Ssd, Hdd, Mem, SpdkDisk, Ufs] {
            assert_eq!(
                accepts_fill_storage(requested, actual),
                matches!(
                    (requested, actual),
                    (Disk, Ssd | Hdd) | (Ssd, Ssd) | (Hdd, Hdd)
                )
            );
        }
    }
}

#[test]
fn read_through_disk_receipts_follow_finalized_media_through_replay() {
    use StorageType::*;
    for (policy, actual, len, ok) in [
        (None, Ssd, 42, true),
        (None, Hdd, 16 * MIB, true),
        (Some(Ssd), Ssd, 42, true),
        (Some(Hdd), Hdd, 42, true),
        (Some(Ssd), Hdd, 42, false),
        (Some(Hdd), Ssd, 42, false),
    ] {
        let (mut source, fs, m) = logged_storage(policy);
        worker(&fs);
        let a = claim_size(&fs, &m, 1, len);
        let mut r = allocate(&fs, &a);
        let mut block = fs.allocate_stage_block(&a).unwrap().block;
        assert_eq!(block.storage_type, policy.unwrap_or_default());
        block.len = len;
        let mut conf = disk_conf(&source.dir);
        conf.worker.data_dir = vec![format!(
            "[{}:64MB]{}",
            actual.as_str_name(),
            source.dir.join("worker").display()
        )];
        {
            let mut disk = VfsDataset::from_conf("media", &conf).unwrap();
            r.storage = write_disk(&mut disk, &block);
            assert_eq!(r.storage, actual);
        }
        conf.format_worker = false;
        let mut disk = VfsDataset::from_conf("media", &conf).unwrap();
        for storage in [Disk, Mem, SpdkDisk, Ufs] {
            let mut bad = r.clone();
            bad.storage = storage;
            assert!(fs.seal_stage(&a, bad).is_err());
        }
        if !ok {
            assert!(fs.seal_stage(&a, r.clone()).is_err());
            assert!(!fs.exists(a.object.target()).unwrap());
            assert!(fs.abort_stage(&a).unwrap());
            drop(a);
            source.dispatch(&fs, r.block);
            disk.remove_block(&block).unwrap();
            report_stage(&fs, r.block, false, BlockReportStatus::Deleted);
            assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
            assert_eq!(balance(&fs), 0);
            continue;
        }
        fs.seal_stage(&a, r.clone()).unwrap();
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Unknown);
        source.apply(&fs);
        assert_eq!(fs.publish_stage(&a).unwrap(), Publication::Published);
        drop(a);
        let dst = fresh_log();
        let mut rec = fs
            .retire_fill_trial(1, "s")
            .unwrap()
            .recover_fill_trial(dst.js(), &source.js().journal_loader())
            .unwrap();
        // Check the persisted location before any inventory could repair it.
        {
            let d = rec.fs.fs_dir.read();
            // get_last_inode returns a non-owning pointer into the resolved path.
            let path = raw(&d, "/cache/object").unwrap();
            let n = path.get_last_inode().unwrap();
            let f = n.as_file_ref().unwrap();
            assert_eq!(f.block_ids(), [r.block]);
            let locs = d.get_locations(&f.blocks[0]).unwrap();
            assert_eq!(locs.len(), 1);
            assert_eq!(locs[0].storage_type, actual);
        }
        worker(&rec.fs);
        assert_eq!(
            rec.reconcile(&disk, i64::MAX).unwrap(),
            Publication::Published
        );
        let meta = disk.get_readable_block(r.block).unwrap();
        let (_, dir) = disk.layout_for(meta).unwrap();
        assert_eq!(
            std::fs::read(FileLayout::block_path(&dir, meta).unwrap()).unwrap(),
            vec![13u8; len as usize]
        );
    }
}

#[test]
fn read_through_disk_multiblock_miss_does_not_allocate() {
    let (_log, fs, m) = logged_storage(None);
    worker(&fs);
    let len = m.block_size() + 1;
    let term = fs.master_monitor.term();
    let v = ReadView {
        serving_term: Some(term),
        generation: 1,
        mount: &m,
        principal: Some("reader"),
        target: "/cache/large",
        version: "\"v1\"",
        length: len,
        cached: false,
        worker: 1,
        session: "s",
    };
    let r = AcquireReadThroughRequest {
        request_id: 1,
        path: v.target.into(),
        length: len,
        version: v.version.into(),
        miss: ReadThroughMiss {
            term,
            generation: 1,
            mount_id: 9,
            fingerprint: m.fingerprint().into(),
            block_size: m.block_size(),
        },
    };
    assert_eq!(
        m.route(len, 0, true),
        curvine_config::read_through::Route::MultiBlock
    );
    assert!(fs.claim_fill(&v, &r).is_err());
    assert_eq!(balance(&fs), 0);
    assert!(fs.fs_dir.read().fills.as_ref().unwrap().current.is_empty());
}

#[test]
fn read_through_control_claim_prepare_fence_and_abort() {
    use crate::master::read_through::service::Control;
    use curvine_proto::{ReadThroughOutcome as Why, RtControl, RtOp::*, READ_THROUGH_PROTOCOL};
    use curvine_rpc::read_through_auth::Pair::{ClientMaster, WorkerMaster};
    let (fs, mount) = setup();
    worker(&fs);
    let (_, req) = read_request(&fs, &mount, 41, 42, 1, "s");
    let mut c = Control::new(fs.clone(), mount, 1);
    let mut q = RtControl {
        op: RtRegister as i32,
        protocol: READ_THROUGH_PROTOCOL,
        worker: 1,
        session: "s".into(),
        ..Default::default()
    };
    assert_eq!(c.dispatch(ClientMaster, &q), Err(Why::RtDenied));
    c.dispatch(WorkerMaster, &q).unwrap();
    let grant = c.acquire(&req).unwrap().grant.unwrap();
    assert_eq!(c.acquire(&req).unwrap().grant, Some(grant.clone()));
    let mut other = req.clone();
    other.request_id += 1;
    assert_eq!(c.acquire(&other).unwrap().outcome(), Why::RtBusy);
    q.op = RtClaim as i32;
    q.ticket = grant.ticket;
    assert!(c.dispatch(ClientMaster, &q).is_err());
    let reply = c.dispatch(WorkerMaster, &q).unwrap();
    assert_eq!(reply.request, Some(req.clone()));
    assert!(c.dispatch(WorkerMaster, &q).is_err());
    q.op = RtPrepare as i32;
    q.verified = Some(other);
    assert!(c.dispatch(WorkerMaster, &q).is_err());
    q.verified = Some(req.clone());
    let prepared = c.dispatch(WorkerMaster, &q).unwrap();
    let replay = c.dispatch(WorkerMaster, &q).unwrap();
    assert_eq!(prepared.block, replay.block);
    assert_eq!(prepared.attempt, replay.attempt);
    assert!(!fs.exists(&req.path).unwrap());
    q.attempt = prepared.attempt.unwrap();
    q.op = RtAbort as i32;
    q.session = "old".into();
    assert!(c.dispatch(WorkerMaster, &q).is_err());
    q.session = "s".into();
    assert!(c.dispatch(WorkerMaster, &q).is_ok());
    assert!(c.dispatch(WorkerMaster, &q).is_ok());
    q.op = RtPrepare as i32;
    assert!(c.dispatch(WorkerMaster, &q).is_err());
    q.op = RtFinish as i32;
    c.dispatch(WorkerMaster, &q).unwrap();
    assert!(!fs.exists(&req.path).unwrap());
}

#[path = "tests/control.rs"]
mod control;
