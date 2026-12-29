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
use crate::master::read_through::service::Control;
use curvine_proto::{ReadThroughOutcome as Why, RtControl, RtOp::*, READ_THROUGH_PROTOCOL};
use curvine_rpc::read_through_auth::Pair::{ClientMaster, WorkerMaster};

fn registered(fs: &MasterFilesystem, mount: &EligibleMount) -> Control {
    worker(fs);
    let mut control = Control::new(fs.clone(), mount.clone(), 1);
    control.dispatch(WorkerMaster, &message()).unwrap();
    control
}

fn message() -> RtControl {
    RtControl {
        op: RtRegister as i32,
        protocol: READ_THROUGH_PROTOCOL,
        worker: 1,
        session: "s".into(),
        ..Default::default()
    }
}

fn claimed(
    c: &mut Control,
    fs: &MasterFilesystem,
    m: &EligibleMount,
    id: u64,
    path: &str,
) -> RtControl {
    let (_, mut req) = read_request(fs, m, id, 42, 1, "s");
    req.path = path.into();
    let mut q = message();
    q.op = RtClaim as i32;
    q.ticket = c.acquire(&req).unwrap().grant.unwrap().ticket;
    c.dispatch(WorkerMaster, &q).unwrap();
    q.op = RtPrepare as i32;
    q.verified = Some(req);
    q
}

fn abandon(q: &RtControl) -> RtControl {
    RtControl {
        ticket: q.ticket.clone(),
        op: RtAbandonPrepare as i32,
        ..message()
    }
}

#[test]
fn read_through_control_abandon_orders_and_expiry() {
    let (fs, mount) = setup();
    let mut c = registered(&fs, &mount);
    let p = claimed(&mut c, &fs, &mount, 1, "/cache/early");
    let early = abandon(&p);
    assert!(c.dispatch(ClientMaster, &early).is_err());
    let reply = c.dispatch(WorkerMaster, &early).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &p), Err(Why::RtStale));
    let p = claimed(&mut c, &fs, &mount, 2, "/cache/late");
    let allocated = c.dispatch(WorkerMaster, &p).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &early).unwrap(), reply);
    let late = abandon(&p);
    let mut old = late.clone();
    old.session = "old".into();
    assert!(c.dispatch(WorkerMaster, &old).is_err());
    let mut wrong = late.clone();
    wrong.ticket.push('x');
    assert!(c.dispatch(WorkerMaster, &wrong).is_err());
    // Lost compensation and Finish alone cannot certify writer exit.
    c.dispatch(
        WorkerMaster,
        &RtControl {
            op: RtFinish as i32,
            ..late.clone()
        },
    )
    .unwrap();
    c.expire_reads();
    let next = claimed(&mut c, &fs, &mount, 3, "/cache/next");
    assert_eq!(c.dispatch(WorkerMaster, &next), Err(Why::RtBusy));
    let result = c.dispatch(WorkerMaster, &late).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &late).unwrap(), result);
    let successor = c.dispatch(WorkerMaster, &next).unwrap();
    assert_ne!(allocated.block, successor.block);
    assert_eq!(c.dispatch(WorkerMaster, &p), Err(Why::RtStale));
    let _ = c.dispatch(WorkerMaster, &late);
    assert_eq!(
        c.dispatch(WorkerMaster, &next).unwrap().block,
        successor.block
    );
    c.dispatch(WorkerMaster, &abandon(&next)).unwrap();
}

fn commit(c: &mut Control, fs: &MasterFilesystem, m: &EligibleMount) -> RtControl {
    let p = claimed(c, fs, m, 101, "/cache/object");
    let prepared = c.dispatch(WorkerMaster, &p).unwrap();
    receipt_for(p, prepared)
}

fn receipt_for(p: RtControl, prepared: curvine_proto::RtResponse) -> RtControl {
    RtControl {
        op: RtCommit as i32,
        attempt: prepared.attempt.unwrap(),
        verified: None,
        receipt: Some(curvine_proto::RtReceipt {
            block: prepared.block.unwrap().id,
            storage: StorageType::Ssd.into(),
            offset: 0,
            contiguous: 42,
            eof: true,
            closed: true,
            etag: "\"v1\"".into(),
            mtime: 123,
        }),
        ..p
    }
}

fn status(q: &RtControl) -> RtControl {
    RtControl {
        op: RtStatus as i32,
        receipt: None,
        ..q.clone()
    }
}

#[test]
fn read_through_control_status_cannot_start_late_rename() {
    use curvine_proto::RtPublication::*;
    let (mut log, fs, m) = logged();
    let mut c = registered(&fs, &m);
    // Keep the journal slot busy until the first commit has sealed the data.
    {
        let old = claim(&fs, &m, 80);
        fs.begin_stage(&old).unwrap();
        assert!(fs.abort_stage(&old).unwrap());
    }
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().waiting, 1);
    let q = commit(&mut c, &fs, &m);
    assert_eq!(
        c.dispatch(WorkerMaster, &q).unwrap().publication,
        Some(RtUnknown as i32)
    );
    assert!(!fs.exists("/cache/object").unwrap());
    assert!(c.dispatch(WorkerMaster, &abandon(&q)).is_err());
    log.apply(&fs);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().removed, 1);
    c.expire_write();
    let reply = c.dispatch(WorkerMaster, &status(&q)).unwrap();
    assert!(
        !fs.exists("/cache/object").unwrap(),
        "Status published after grant expiry"
    );
    assert_eq!(reply.publication, Some(RtStaleResult as i32));
    assert!(fs.fs_dir.read().take_entries().is_empty());
    let next = claimed(&mut c, &fs, &m, 102, "/cache/next");
    c.dispatch(WorkerMaster, &next).unwrap();
    c.dispatch(WorkerMaster, &abandon(&next)).unwrap();
}

#[test]
fn read_through_control_deadline_under_lock() {
    use curvine_proto::RtPublication::*;
    use std::sync::mpsc;
    for stop_at in [1, 2] {
        let (_log, fs, m) = logged();
        let mut c = registered(&fs, &m);
        let q = commit(&mut c, &fs, &m);
        let (reached, waiting) = mpsc::sync_channel(1);
        let (resume, paused) = mpsc::sync_channel(1);
        let calls = std::cell::Cell::new(0);
        c.admission_clock = Some(Box::new(move |until| {
            calls.set(calls.get() + 1);
            if calls.get() != stop_at {
                return until - Duration::from_nanos(1);
            }
            reached.send(()).unwrap();
            paused.recv_timeout(Duration::from_secs(5)).unwrap();
            if stop_at == 1 {
                until
            } else {
                until + Duration::from_nanos(1)
            }
        }));
        std::thread::scope(|scope| {
            let task = scope.spawn(|| c.dispatch(WorkerMaster, &q));
            waiting.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(fs.fs_dir.try_read().is_err());
            resume.send(()).unwrap();
            assert_eq!(
                task.join().unwrap().unwrap().publication,
                Some(RtStaleResult as i32)
            );
        });
        assert_eq!(
            c.dispatch(WorkerMaster, &q).unwrap().publication,
            Some(RtStaleResult as i32)
        );
        c.dispatch(
            WorkerMaster,
            &RtControl {
                op: RtFinish as i32,
                ..abandon(&q)
            },
        )
        .unwrap();
        let entries = fs.fs_dir.read().take_entries();
        assert!(!entries.iter().any(|e| matches!(e, JournalEntry::Rename(_))));
        assert_eq!(
            entries
                .iter()
                .any(|e| matches!(e, JournalEntry::CompleteFile(_))),
            stop_at == 2
        );
        assert!(!fs.exists("/cache/object").unwrap());
        let next = claimed(&mut c, &fs, &m, 201, "/cache/object");
        c.dispatch(WorkerMaster, &next).unwrap();
        c.dispatch(WorkerMaster, &abandon(&next)).unwrap();
    }
}

#[test]
fn read_through_control_late_confirmation_is_not_new_publication() {
    use curvine_proto::RtPublication::*;
    let (mut log, fs, m) = logged();
    let mut c = registered(&fs, &m);
    let q = commit(&mut c, &fs, &m);
    assert_eq!(
        c.dispatch(WorkerMaster, &q).unwrap().publication,
        Some(RtUnknown as i32)
    );
    c.expire_write();
    fs.fs_dir
        .write()
        .fills
        .as_mut()
        .unwrap()
        .attempts
        .expire_internal_grant();
    assert!(c.dispatch(WorkerMaster, &abandon(&q)).is_err());
    assert_eq!(
        c.dispatch(WorkerMaster, &status(&q)).unwrap().publication,
        Some(RtUnknown as i32)
    );
    // The final path is already visible while the exact rename is still unconfirmed.
    let visible = fs.file_status("/cache/object").unwrap();
    assert!(visible.is_complete);
    assert_eq!(visible.len, 42);
    let ops = fs.fs_dir.read().take_entries();
    let mut renames = ops.iter().filter_map(|op| match op {
        JournalEntry::Rename(entry) => Some(entry),
        _ => None,
    });
    assert_eq!(renames.next().unwrap().dst, "/cache/object");
    assert!(renames.next().is_none());
    log.apply_ops(ops);
    for request in [status(&q), q] {
        assert_eq!(
            c.dispatch(WorkerMaster, &request).unwrap().publication,
            Some(RtPublished as i32)
        );
    }
    assert!(fs.fs_dir.read().take_entries().is_empty());
    let confirmed = fs.file_status("/cache/object").unwrap();
    assert_eq!(confirmed.id, visible.id);
    assert_eq!(confirmed.len, visible.len);
}

#[test]
fn read_through_registration_never_transfers_writer() {
    let (fs, m) = setup();
    let mut c = registered(&fs, &m);
    let p = claimed(&mut c, &fs, &m, 1, "/cache/object");
    let first = c.dispatch(WorkerMaster, &p).unwrap();
    let mut wrong = message();
    wrong.session = "old".into();
    assert!(c.dispatch(WorkerMaster, &wrong).is_err());
    for _ in 0..3 {
        c.dispatch(WorkerMaster, &message()).unwrap();
    }
    let other = claimed(&mut c, &fs, &m, 2, "/cache/next");
    assert_eq!(c.dispatch(WorkerMaster, &other), Err(Why::RtBusy));
    assert_eq!(c.dispatch(WorkerMaster, &p).unwrap().block, first.block);
    c.dispatch(WorkerMaster, &abandon(&p)).unwrap();
    let mut restarted = Control::new(fs.clone(), m.clone(), 1);
    restarted.dispatch(WorkerMaster, &message()).unwrap();
    assert!(restarted.dispatch(WorkerMaster, &other).is_err());
}

fn multi_workers(fs: &MasterFilesystem) {
    fs.fs_dir.write().trial().unwrap().multi = true;
    for id in 1..=4 {
        worker_on(fs, id);
        let mut wm = fs.worker_manager.write();
        let w = wm.worker_map.workers.get_mut(&id).unwrap();
        w.address.ip_addr = "127.0.0.1".into();
        w.address.rpc_port = 9000 + id;
        w.storage_map.insert(
            "test".into(),
            curvine_model::StorageInfo {
                available: 1 << 30,
                capacity: 1 << 30,
                storage_type: StorageType::Ssd,
                ..Default::default()
            },
        );
    }
}

#[test]
fn read_through_target_only_reserves_the_claimed_worker() {
    let (fs, m) = setup();
    multi_workers(&fs);
    let (v, q) = read_request(&fs, &m, 1, 42, 3, "s");
    let a = fs.claim_fill(&v, &q).unwrap();
    let receipt = allocate(&fs, &a);
    assert_eq!(receipt.worker, 3);
    let wm = fs.worker_manager.read();
    for id in 1..=4 {
        assert_eq!(
            wm.get_worker(id).unwrap().scheduled_bytes,
            if id == 3 { m.block_size() } else { 0 }
        );
    }
}
#[test]
fn read_through_target_losing_capacity_never_redirects() {
    let (fs, m) = setup();
    multi_workers(&fs);
    let a = claim(&fs, &m, 1);
    fs.begin_stage(&a).unwrap();
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .storage_map
        .get_mut("test")
        .unwrap()
        .failed = true;
    assert!(fs.allocate_stage_block(&a).is_err());
    assert!(fs
        .worker_manager
        .read()
        .worker_map
        .workers
        .values()
        .all(|w| w.scheduled_bytes == 0));
}

#[test]
fn read_through_prepare_waits_for_exact_add_block() {
    let (mut log, fs, m) = logged();
    let mut c = registered(&fs, &m);
    multi_workers(&fs);
    let q = claimed(&mut c, &fs, &m, 1, "/cache/object");
    let pending = c.dispatch(WorkerMaster, &q).unwrap();
    assert_eq!(pending.prepare_pending, Some(true));
    assert!(pending.block.is_none());
    let ops = fs.fs_dir.read().take_entries();
    let mut wrong = ops.clone();
    for op in &mut wrong {
        if let JournalEntry::AddBlock(e) = op {
            e.op_id += 1;
        }
    }
    log.apply_ops(wrong);
    assert_eq!(c.dispatch(WorkerMaster, &q).unwrap(), pending);
    log.apply_ops(ops);
    let ready = c.dispatch(WorkerMaster, &q).unwrap();
    assert!(ready.block.is_some());
    assert_eq!(c.dispatch(WorkerMaster, &q).unwrap().block, ready.block);
    assert!(fs.fs_dir.read().take_entries().is_empty());
}

fn cluster_control(fs: &MasterFilesystem, m: &EligibleMount) -> Control {
    use curvine_config::read_through::{Topology, WorkerEndpoint};
    multi_workers(fs);
    fs.fs_dir
        .write()
        .trial()
        .unwrap()
        .attempts
        .set_limit(4, false);
    let topology = Topology {
        cluster: "test".into(),
        masters: vec![],
        workers: (1..=4)
            .map(|id| WorkerEndpoint {
                id,
                rpc: format!("127.0.0.1:{}", 9000 + id).parse().unwrap(),
                addr: format!("127.0.0.1:{}", 9100 + id).parse().unwrap(),
            })
            .collect(),
    };
    let mut c = Control::cluster(fs.clone(), m.clone(), topology);
    let mut q = message();
    q.protocol = curvine_proto::READ_THROUGH_CLUSTER_PROTOCOL;
    for worker in 1..=4 {
        q.worker = worker;
        c.dispatch(WorkerMaster, &q).unwrap();
    }
    c
}

fn prepared_request(
    c: &mut Control,
    fs: &MasterFilesystem,
    m: &EligibleMount,
    id: u64,
) -> RtControl {
    let (_, mut req) = read_request(fs, m, id, 42, 1, "s");
    req.path = format!("/cache/{id}");
    let g = c.acquire(&req).unwrap().grant.unwrap();
    let mut q = RtControl {
        op: RtClaim as i32,
        protocol: curvine_proto::READ_THROUGH_CLUSTER_PROTOCOL,
        worker: g.worker,
        ticket: g.ticket,
        leader_term: Some(g.term),
        ..message()
    };
    c.dispatch(WorkerMaster, &q).unwrap();
    q.op = RtPrepare as i32;
    q.verified = Some(req);
    q
}

#[test]
fn read_through_four_workers_replay_and_wrong_owner() {
    let (fs, m) = setup();
    let mut c = cluster_control(&fs, &m);
    let mut q = message();
    q.protocol = curvine_proto::READ_THROUGH_CLUSTER_PROTOCOL;
    for id in 1..=40 {
        let (_, mut req) = read_request(&fs, &m, id, 42, 1, "s");
        req.path = format!("/cache/{id}");
        let grant = c.acquire(&req).unwrap().grant.unwrap();
        assert_eq!(grant.worker, 1 + (id as u32 - 1) % 4);
        assert_eq!(grant, c.acquire(&req).unwrap().grant.unwrap());
        q.leader_term = Some(grant.term);
        q.op = RtClaim as i32;
        q.worker = grant.worker;
        q.ticket = grant.ticket;
        let mut late = q.clone();
        late.leader_term = Some(grant.term + 1);
        assert_eq!(c.dispatch(WorkerMaster, &late), Err(Why::RtStale));
        let mut impostor = q.clone();
        impostor.worker = q.worker % 4 + 1;
        assert_eq!(c.dispatch(WorkerMaster, &impostor), Err(Why::RtDenied));
        c.dispatch(WorkerMaster, &q).unwrap();
        q.op = RtFinish as i32;
        q.worker = grant.worker % 4 + 1;
        assert!(c.dispatch(WorkerMaster, &q).is_err());
        q.worker = grant.worker;
        c.dispatch(WorkerMaster, &q).unwrap();
    }
}

#[test]
fn read_through_reentry_requires_clean_applied_epoch() {
    for dirty in [false, true] {
        let (fs, m) = setup();
        multi_workers(&fs);
        if dirty {
            let a = claim(&fs, &m, 1);
            fs.begin_stage(&a).unwrap();
        }
        let start = || {
            fs.install_trial(
                m.clone(),
                1,
                Duration::from_secs(30),
                TrialState::Running,
                Some((4, false)),
            )
        };
        assert!(start().is_err());
        fs.master_monitor.set_term_for_test(42);
        assert!(fs.serving_epoch().is_err());
        assert!(start().is_err());
        fs.master_monitor.set_applied_term_for_test(42);
        assert_eq!(start().is_ok(), !dirty);
    }
}

#[test]
fn read_through_pending_delete_fences_another_worker() {
    let (mut log, fs, m) = logged();
    multi_workers(&fs);
    let a = claim(&fs, &m, 1);
    let old = allocate(&fs, &a);
    log.apply(&fs);
    drop(a);
    log.dispatch(&fs, old.block);
    let (v, req) = read_request(&fs, &m, 2, 42, 2, "s");
    assert!(fs.claim_fill(&v, &req).is_err());
    assert_eq!(
        fs.worker_manager
            .read()
            .get_worker(2)
            .unwrap()
            .scheduled_bytes,
        0
    );
    assert_eq!(balance(&fs), m.block_size());
}

#[test]
fn read_through_replaced_session_cannot_take_bound_credit() {
    let (mut log, fs, m) = logged();
    multi_workers(&fs);
    let a = claim(&fs, &m, 1);
    let other = 4096;
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .schedule_bytes(other);
    let old = allocate(&fs, &a);
    assert_eq!(balance(&fs), other + m.block_size());
    log.apply(&fs);
    assert!(fs.allocation_ready(&a, old.block).unwrap());
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "new".into();
    assert!(fs.allocation_ready(&a, old.block).is_err());
    assert!(fs.seal_stage(&a, old).is_err());
    assert_eq!(balance(&fs), other + m.block_size());
}

#[test]
fn read_through_restore_fences_old_allocation() {
    let (mut log, fs, m) = logged();
    multi_workers(&fs);
    let a = claim(&fs, &m, 1);
    let b = allocate(&fs, &a);
    log.apply(&fs);
    let checkpoint = fs.fs_dir.read().create_checkpoint(19).unwrap();
    fs.fs_dir.write().restore(checkpoint, 0).unwrap();
    assert!(fs.allocation_ready(&a, b.block).is_err());
    assert!(fs.seal_stage(&a, b).is_err());
    assert!(fs
        .install_trial(
            m,
            1,
            Duration::from_secs(30),
            TrialState::Running,
            Some((4, false))
        )
        .is_err());
    assert!(!fs.exists("/cache/object").unwrap());
}

#[test]
fn read_through_early_reclaim_never_rebinds_another_credit() {
    let (fs, m) = setup();
    multi_workers(&fs);
    let a = claim(&fs, &m, 1);
    let b = allocate(&fs, &a);
    let mut wm = fs.worker_manager.write();
    let w = wm.worker_map.workers.get_mut(&1).unwrap();
    assert_eq!(w.scheduled_blocks[&b.block].1, m.block_size());
    w.expire_scheduled_bytes(u64::MAX, 1);
    w.schedule_bytes(4096);
    w.bind_scheduled_block(99, 4096);
    w.settle_scheduled_block(b.block, 0);
    assert_eq!(w.scheduled_bytes, 4096);
    assert_eq!(w.scheduled_blocks[&99].1, 4096);
}

#[test]
fn read_through_sweeper_cannot_overtake_another_worker() {
    let (mut log, fs, m) = logged();
    multi_workers(&fs);
    let old = claim(&fs, &m, 1);
    allocate(&fs, &old);
    assert!(fs.abort_stage(&old).unwrap());
    drop(old);
    let (v, req) = read_request(&fs, &m, 2, 42, 2, "s");
    assert!(fs.claim_fill(&v, &req).is_err());
    log.apply(&fs);
    let new = fs.claim_fill(&v, &req).unwrap();
    let block = allocate(&fs, &new);
    log.apply(&fs);
    assert_eq!(fs.sweep_at(None, 32, i64::MAX).unwrap().waiting, 1);
    assert!(fs.fs_dir.read().take_entries().is_empty());
    assert!(fs.allocation_ready(&new, block.block).unwrap());
    fs.seal_stage(&new, block).unwrap();
    log.apply(&fs);
    assert_eq!(fs.publish_stage(&new).unwrap(), Publication::Unknown);
    log.apply(&fs);
    assert_eq!(fs.publish_stage(&new).unwrap(), Publication::Published);
}

#[test]
fn read_through_reconcile_requires_exact_rename_without_status() {
    use curvine_proto::RtPublication::*;
    for lost_session in [true, false] {
        let (mut log, fs, m) = logged();
        let mut c = cluster_control(&fs, &m);
        let p = prepared_request(&mut c, &fs, &m, 1);
        assert_eq!(
            c.dispatch(WorkerMaster, &p).unwrap().prepare_pending,
            Some(true)
        );
        let allocation = fs.fs_dir.read().take_entries();
        log.apply_ops(allocation);
        let q = receipt_for(p.clone(), c.dispatch(WorkerMaster, &p).unwrap());
        assert_eq!(
            c.dispatch(WorkerMaster, &q).unwrap().publication,
            Some(RtUnknown as i32)
        );
        let ops = fs.fs_dir.read().take_entries();
        let mut wrong = ops.clone();
        for entry in &mut wrong {
            if let JournalEntry::Rename(r) = entry {
                r.op_id += 1;
            }
        }
        log.apply_ops(wrong);
        c.reconcile();
        let next = prepared_request(&mut c, &fs, &m, 2);
        assert_eq!(
            fs.fill_phase(c.writer(q.worker)).unwrap(),
            Phase::Publishing
        );
        assert_ne!(q.worker, next.worker);
        log.apply_ops(ops);
        if lost_session {
            fs.worker_manager
                .write()
                .worker_map
                .workers
                .get_mut(&q.worker)
                .unwrap()
                .worker_session_id = "new".into();
        } else {
            assert_eq!(
                c.dispatch(WorkerMaster, &status(&q)).unwrap().publication,
                Some(RtPublished as i32)
            );
        }
        c.reconcile();
        c.reconcile();
        assert!(fs.fs_dir.read().take_entries().is_empty());
        assert!(fs.file_status("/cache/1").unwrap().is_complete);
        let replay = c.dispatch(WorkerMaster, &status(&q));
        if lost_session {
            assert!(replay.is_err());
        } else {
            assert_eq!(replay.unwrap().publication, Some(RtPublished as i32));
        }
        assert_eq!(
            c.dispatch(WorkerMaster, &next).unwrap().prepare_pending,
            Some(true)
        );
    }
}

#[test]
fn read_through_unissued_deadline_releases_only_the_attempt() {
    for first in [true, false] {
        let (mut log, fs, m) = logged();
        let mut c = cluster_control(&fs, &m);
        let q = prepared_request(&mut c, &fs, &m, 1);
        let ordinary = 16 << 20;
        let reserve = || {
            let mut wm = fs.worker_manager.write();
            let w = wm.worker_map.workers.get_mut(&1).unwrap();
            w.schedule_bytes(ordinary);
            w.bind_scheduled_block(99, ordinary);
        };
        if first {
            reserve();
            c.admission_clock = Some(Box::new(|until| until));
            assert_eq!(c.dispatch(WorkerMaster, &q), Err(Why::RtStale));
            c.admission_clock = None;
        } else {
            assert_eq!(
                c.dispatch(WorkerMaster, &q).unwrap().prepare_pending,
                Some(true)
            );
            reserve();
            c.expire_write();
            c.reconcile();
        }
        log.apply(&fs);
        c.reconcile();
        assert_eq!(c.dispatch(WorkerMaster, &q), Err(Why::RtStale));
        assert!(fs.file_status("/cache/1").is_err());
        {
            let wm = fs.worker_manager.read();
            let w = wm.get_worker(1).unwrap();
            assert_eq!(w.scheduled_blocks[&99].1, ordinary);
            assert_eq!(w.scheduled_bytes, ordinary + m.block_size());
            for id in 2..=4 {
                assert_eq!(wm.get_worker(id).unwrap().scheduled_bytes, 0);
            }
        }
        let next = prepared_request(&mut c, &fs, &m, 2);
        assert_eq!(
            c.dispatch(WorkerMaster, &next).unwrap().prepare_pending,
            Some(true)
        );
    }
}

#[test]
fn read_through_lost_writable_response_still_pins_writer() {
    let (mut log, fs, m) = logged();
    let mut c = cluster_control(&fs, &m);
    let q = prepared_request(&mut c, &fs, &m, 1);
    c.dispatch(WorkerMaster, &q).unwrap();
    log.apply(&fs);
    let ready = c.dispatch(WorkerMaster, &q).unwrap();
    assert!(ready.block.is_some());
    assert_eq!(c.dispatch(WorkerMaster, &q).unwrap().block, ready.block);
    let next = prepared_request(&mut c, &fs, &m, 2);
    let credit = balance(&fs);
    c.expire_write();
    assert_eq!(c.dispatch(WorkerMaster, &q), Err(Why::RtStale));
    c.reconcile();
    let cancel = RtControl {
        op: RtAbandonPrepare as i32,
        verified: None,
        ..q
    };
    assert!(c.dispatch(WorkerMaster, &cancel).is_err());
    assert!(c.dispatch(WorkerMaster, &next).is_err());
    assert!(fs.poc_access(&m).unwrap().1);
    assert!(fs.sweep_at(None, 8, i64::MAX).is_err());
    assert_eq!(balance(&fs), credit);
    assert!(fs.fs_dir.read().take_entries().is_empty());
}

#[test]
fn read_through_unproven_exit_pauses_even_after_registration() {
    for lost_owner in [true, false] {
        let (mut log, fs, m) = logged();
        let mut c = cluster_control(&fs, &m);
        let q = prepared_request(&mut c, &fs, &m, 1);
        c.dispatch(WorkerMaster, &q).unwrap();
        log.apply(&fs);
        let commit = receipt_for(q.clone(), c.dispatch(WorkerMaster, &q).unwrap());
        let credit = balance(&fs);
        if lost_owner {
            drop(c);
        } else {
            fs.worker_manager
                .write()
                .worker_map
                .workers
                .get_mut(&q.worker)
                .unwrap()
                .worker_session_id = "new".into();
            assert!(c.dispatch(WorkerMaster, &commit).is_err());
        }
        assert!(fs.sweep_at(None, 8, i64::MAX).is_err());
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&q.worker)
            .unwrap()
            .worker_session_id = "s".into();
        assert!(fs.poc_access(&m).unwrap().1);
        assert_eq!(balance(&fs), credit);
        assert!(fs.fs_dir.read().take_entries().is_empty());
    }
}

#[test]
fn read_through_only_verified_pause_allows_fresh_client_bypass() {
    for deletion in [false, true] {
        let (mut log, fs, m) = logged();
        let mut c = cluster_control(&fs, &m);
        let q = prepared_request(&mut c, &fs, &m, 1);
        let (_, mut fresh) = read_request(&fs, &m, 2, 42, 2, "s");
        let snap = RtControl {
            op: RtSnapshot as i32,
            protocol: q.protocol,
            worker: 0,
            ..Default::default()
        };
        assert!(c.dispatch(ClientMaster, &snap).is_ok());
        if deletion {
            let a = claim(&fs, &m, 50);
            let old = allocate(&fs, &a);
            log.apply(&fs);
            drop(a);
            log.dispatch(&fs, old.block);
            fs.worker_manager
                .write()
                .worker_map
                .workers
                .get_mut(&1)
                .unwrap()
                .worker_session_id = "replacement".into();
            assert!(fs.sweep_stages(None, 1).is_err());
        } else {
            assert!(c.dispatch(WorkerMaster, &q).unwrap().block.is_none());
            fs.fs_dir
                .write()
                .check_fill_deadline(std::time::Instant::now() + Duration::from_secs(3600));
        }
        let credit = balance(&fs);
        assert_eq!(c.dispatch(ClientMaster, &snap), Err(Why::RtBypass));
        assert_eq!(c.acquire(&fresh), Err(Why::RtBypass));
        assert_eq!(c.acquire(q.verified.as_ref().unwrap()), Err(Why::RtStale));
        assert!(c.dispatch(WorkerMaster, &q).is_err());
        fresh.miss.generation += 1;
        assert_eq!(c.acquire(&fresh), Err(Why::RtStale));
        fresh.miss.generation -= 1;
        fresh.version = "invalid".into();
        assert_eq!(c.acquire(&fresh), Err(Why::RtDenied));
        assert_eq!(balance(&fs), credit);
        fs.fs_dir.write().invalidate_mount(m.info().mount_id, None);
        assert_eq!(c.dispatch(ClientMaster, &snap), Err(Why::RtStale));
    }
    let (fs, m) = setup();
    let mut c = cluster_control(&fs, &m);
    let (_, request) = read_request(&fs, &m, 1, 42, 1, "s");
    fs.fs_dir.write().halt_fill();
    assert_eq!(c.acquire(&request), Err(Why::RtStale));
}

#[test]
fn read_through_confirmation_slots_do_not_evict_or_cross_ack() {
    let (_log, fs, _m) = logged();
    let d = fs.fs_dir.read();
    let journal = &d.journal_writer;
    for name in ["a", "b", "c", "d"] {
        assert!(journal.expect_fill(name, Some("dst"), 7));
    }
    assert!(!journal.expect_fill("e", Some("dst"), 7));
    assert!(!journal.allocation_room(|_| false));
    assert!(journal.expect_fill("/cache/.curvine-rt-stage/delete", None, 7));
    assert!(!journal.expect_fill("another", None, 7));
    assert!(!journal.expect_fill("a", None, 7));
    journal
        .log_delete(&d, "/cache/.curvine-rt-stage/delete", 1)
        .unwrap();
    let ops = d.take_entries();
    let delete = ops
        .iter()
        .find(|e| matches!(e, JournalEntry::Delete(_)))
        .unwrap();
    journal.applied_fill(delete, 6);
    assert!(!journal.fill_confirmed("/cache/.curvine-rt-stage/delete", None, 7));
    journal.applied_fill(delete, 7);
    journal.applied_fill(delete, 7);
    assert!(!journal.fill_confirmed("/cache/.curvine-rt-stage/delete", Some("dst"), 7));
    assert!(journal.fill_confirmed("/cache/.curvine-rt-stage/delete", None, 7));
    assert!(journal.expect_fill("/cache/.curvine-rt-stage/delete", None, 7));
    journal.applied_fill(delete, 7);
    assert!(!journal.fill_confirmed("/cache/.curvine-rt-stage/delete", None, 7));
    assert!(!journal.allocation_room(|_| false));
}

#[test]
fn read_through_attempts_keep_mount_fences_with_independent_workers() {
    let (mut log, fs, m) = logged();
    multi_workers(&fs);
    fs.fs_dir
        .write()
        .trial()
        .unwrap()
        .attempts
        .set_limit(4, false);
    let a = claim(&fs, &m, 1);
    let ra = allocate(&fs, &a);
    let (mut v, mut q) = read_request(&fs, &m, 2, 42, 2, "s");
    assert!(fs.claim_fill(&v, &q).is_err());
    v.target = "/cache/other";
    q.path = v.target.into();
    q.request_id = 1;
    assert!(fs.claim_fill(&v, &q).is_err());
    v.principal = Some("other");
    let b = fs.claim_fill(&v, &q).unwrap();
    let rb = allocate(&fs, &b);
    log.apply(&fs);
    assert!(fs.allocation_ready(&b, rb.block).unwrap());
    assert!(fs.allocation_ready(&a, ra.block).unwrap());
    assert!(fs.allocation_ready(&a, rb.block).is_err());
    assert!(fs.abort_stage(&a).unwrap());
    assert!(!fs.abort_stage(&a).unwrap());
    drop(a);
    assert!(fs.allocation_ready(&b, rb.block).unwrap());
    fs.seal_stage(&b, rb).unwrap();
    assert_eq!(fs.publish_stage(&b).unwrap(), Publication::Unknown);
    log.apply(&fs);
    assert_eq!(fs.confirm_publication(&b).unwrap(), Publication::Published);
    assert!(fs.file_status(v.target).unwrap().is_complete);
    assert!(fs.file_status("/cache/object").is_err());
    drop(b);
    v.principal = Some("test");
    v.target = "/cache/object";
    q.path = v.target.into();
    assert!(fs.claim_fill(&v, &q).is_err());
    q.request_id = 3;
    assert!(fs.claim_fill(&v, &q).is_ok());
}

fn four_pending(c: &mut Control, fs: &MasterFilesystem, m: &EligibleMount) -> Vec<RtControl> {
    (1..=4)
        .map(|id| {
            let p = prepared_request(c, fs, m, id);
            assert_eq!(p.worker, id as u32);
            assert_eq!(
                c.dispatch(WorkerMaster, &p).unwrap().prepare_pending,
                Some(true)
            );
            p
        })
        .collect()
}

fn balances(fs: &MasterFilesystem) -> [i64; 4] {
    let wm = fs.worker_manager.read();
    std::array::from_fn(|i| wm.get_worker(i as u32 + 1).unwrap().scheduled_bytes)
}

#[test]
fn read_through_four_parallel_writers_and_independent_delete_ack() {
    use curvine_proto::RtPublication::*;
    let (mut log, fs, m) = logged();
    let mut c = cluster_control(&fs, &m);
    let pending = four_pending(&mut c, &fs, &m);
    log.apply(&fs);
    let writes: Vec<_> = pending
        .into_iter()
        .map(|p| {
            let r = c.dispatch(WorkerMaster, &p).unwrap();
            let block = r.block.as_ref().unwrap().id;
            assert!(fs
                .worker_manager
                .read()
                .get_worker(p.worker)
                .unwrap()
                .scheduled_blocks
                .contains_key(&block));
            receipt_for(p, r)
        })
        .collect();
    let fifth = prepared_request(&mut c, &fs, &m, 5);
    assert_eq!(c.dispatch(WorkerMaster, &fifth), Err(Why::RtBusy));
    assert_eq!(balances(&fs), [m.block_size(); 4]);
    let mut wrong = writes[0].clone();
    wrong.receipt = writes[1].receipt.clone();
    assert!(c.dispatch(WorkerMaster, &wrong).is_err());
    let abort = RtControl {
        op: RtAbort as i32,
        ..status(&writes[0])
    };
    c.dispatch(WorkerMaster, &abort).unwrap();
    let old = writes[0].receipt.as_ref().unwrap().block;
    let ordinary = 12345;
    {
        let mut wm = fs.worker_manager.write();
        let w = wm.worker_map.workers.get_mut(&1).unwrap();
        w.schedule_bytes(ordinary);
        w.bind_scheduled_block(99, ordinary);
    }
    assert!(fs.sweep_at(None, 32, i64::MAX).unwrap().waiting > 0);
    for i in [3, 1, 2] {
        assert_eq!(
            c.dispatch(WorkerMaster, &writes[i]).unwrap().publication,
            Some(RtUnknown as i32)
        );
    }
    let ops = fs.fs_dir.read().take_entries();
    assert_eq!(
        ops.iter()
            .filter(|e| matches!(e, JournalEntry::Rename(_)))
            .count(),
        3
    );
    assert_eq!(
        ops.iter()
            .filter(|e| matches!(e, JournalEntry::Delete(_)))
            .count(),
        1
    );
    log.apply_ops(ops);
    fs.sweep_at(None, 32, i64::MAX).unwrap();
    fs.worker_manager.write().deleted_block(2, old);
    assert_eq!(balance(&fs), m.block_size() + ordinary);
    assert_eq!(
        c.dispatch(WorkerMaster, &fifth).unwrap().prepare_pending,
        Some(true)
    );
    log.apply(&fs);
    let next = receipt_for(fifth.clone(), c.dispatch(WorkerMaster, &fifth).unwrap());
    c.dispatch(WorkerMaster, &abort).unwrap();
    for _ in 0..2 {
        fs.worker_manager.write().deleted_block(1, old);
    }
    assert_eq!(fs.sweep_at(None, 32, i64::MAX).unwrap().removed, 1);
    assert_eq!(balances(&fs), [m.block_size() + ordinary, 42, 42, 42]);
    c.reconcile();
    for i in [2, 3, 1] {
        assert_eq!(
            c.dispatch(WorkerMaster, &status(&writes[i]))
                .unwrap()
                .publication,
            Some(RtPublished as i32)
        );
    }
    c.dispatch(WorkerMaster, &next).unwrap();
    log.apply(&fs);
    c.reconcile();
    assert_eq!(balances(&fs), [42 + ordinary, 42, 42, 42]);
    assert!(fs.file_status("/cache/1").is_err());
    for id in 2..=5 {
        assert!(fs.file_status(format!("/cache/{id}")).unwrap().is_complete);
    }
}

#[test]
fn read_through_lost_peer_fences_seal_rename_grant_and_cleanup() {
    for first_sweep in [false, true] {
        let (mut log, fs, m) = logged();
        let mut c = cluster_control(&fs, &m);
        let pending = four_pending(&mut c, &fs, &m);
        let mut ops = fs.fs_dir.read().take_entries();
        let late=ops.remove(ops.iter().position(|e|matches!(e, JournalEntry::AddBlock(b) if b.blocks[0].locs.as_ref().unwrap()[0].worker_id==3)).unwrap());
        log.apply_ops(ops);
        let mut ready = |i: usize| {
            receipt_for(
                pending[i].clone(),
                c.dispatch(WorkerMaster, &pending[i]).unwrap(),
            )
        };
        let a = ready(0);
        let b = ready(1);
        let d = ready(3);
        let receipt = b.receipt.as_ref().unwrap();
        fs.seal_stage(
            c.writer(2),
            Receipt {
                block: receipt.block,
                worker: 2,
                session: "s".into(),
                storage: StorageType::Ssd,
                offset: 0,
                contiguous: 42,
                eof: true,
                closed: true,
                etag: receipt.etag.clone(),
                ufs_mtime: 123,
            },
        )
        .unwrap();
        log.apply(&fs);
        let before = balances(&fs);
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&1)
            .unwrap()
            .worker_session_id = "new".into();
        if first_sweep {
            assert!(fs.sweep_at(None, 32, i64::MAX).is_err());
        }
        if first_sweep {
            assert_eq!(fs.publish_stage(c.writer(2)).unwrap(), Publication::Unknown);
        } else {
            assert!(fs.publish_stage(c.writer(2)).is_err());
        }
        assert!(fs.sweep_at(None, 32, i64::MAX).is_err());
        assert!(fs.poc_access(&m).unwrap().1);
        log.apply_ops(vec![late]);
        fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&1)
            .unwrap()
            .worker_session_id = "s".into();
        for q in [
            &pending[2],
            &a,
            &b,
            &d,
            &status(&a),
            &RtControl {
                op: RtAbort as i32,
                ..status(&a)
            },
            &RtControl {
                op: RtFinish as i32,
                ..status(&a)
            },
            &RtControl {
                op: RtRegister as i32,
                ..a.clone()
            },
        ] {
            assert!(c.dispatch(WorkerMaster, q).is_err());
        }
        c.reconcile();
        assert_eq!(before, balances(&fs));
        assert!(fs.poc_access(&m).unwrap().1);
        assert!(fs.fs_dir.read().take_entries().is_empty());
        for id in 1..=4 {
            assert!(fs.file_status(format!("/cache/{id}")).is_err());
        }
    }
}

#[test]
fn read_through_four_way_retirement_survives_late_cancel_and_lost_reply() {
    let (mut log, fs, m) = logged();
    let mut c = cluster_control(&fs, &m);
    let pending = four_pending(&mut c, &fs, &m);
    let cancel = RtControl {
        op: RtAbandonPrepare as i32,
        verified: None,
        ..pending[0].clone()
    };
    c.dispatch(WorkerMaster, &cancel).unwrap();
    log.apply(&fs);
    let next = prepared_request(&mut c, &fs, &m, 5);
    assert_eq!(next.worker, 1);
    c.dispatch(WorkerMaster, &next).unwrap();
    log.apply(&fs);
    c.dispatch(WorkerMaster, &cancel).unwrap();
    let mut writes = vec![];
    for p in [&next, &pending[1], &pending[2], &pending[3]] {
        writes.push(receipt_for(p.clone(), c.dispatch(WorkerMaster, p).unwrap()));
    }
    let mut mismatch = status(&writes[0]);
    mismatch.attempt = writes[1].attempt.clone();
    mismatch.op = RtAbort as i32;
    assert!(c.dispatch(WorkerMaster, &mismatch).is_err());
    c.dispatch(WorkerMaster, &writes[0]).unwrap();
    log.apply(&fs);
    c.reconcile();
    c.reconcile();
    assert!(fs.file_status("/cache/5").unwrap().is_complete);
    assert!(fs.fs_dir.read().take_entries().is_empty());
    for q in &writes[1..] {
        c.dispatch(WorkerMaster, q).unwrap();
    }
    log.apply(&fs);
    c.reconcile();
    assert_eq!(balances(&fs), [m.block_size() + 42, 42, 42, 42]);
    for id in 2..=5 {
        assert!(fs.file_status(format!("/cache/{id}")).unwrap().is_complete);
    }
}

#[test]
fn read_through_pause_never_reissues_an_earlier_rename() {
    let (mut log, fs, m) = logged();
    let mut c = cluster_control(&fs, &m);
    let pending = four_pending(&mut c, &fs, &m);
    log.apply(&fs);
    let writes: Vec<_> = pending
        .into_iter()
        .map(|p| receipt_for(p.clone(), c.dispatch(WorkerMaster, &p).unwrap()))
        .collect();
    c.dispatch(WorkerMaster, &writes[3]).unwrap();
    log.apply(&fs);
    c.reconcile();
    let known = fs.file_status("/cache/4").unwrap().id;
    c.dispatch(WorkerMaster, &writes[1]).unwrap();
    let sent = fs.fs_dir.read().take_entries();
    assert_eq!(
        sent.iter()
            .filter(|e| matches!(e, JournalEntry::Rename(_)))
            .count(),
        1
    );
    fs.worker_manager
        .write()
        .worker_map
        .workers
        .get_mut(&1)
        .unwrap()
        .worker_session_id = "new".into();
    assert!(c.dispatch(WorkerMaster, &writes[2]).is_err());
    assert!(fs.poc_access(&m).unwrap().1);
    log.apply_ops(sent);
    c.reconcile();
    assert!(c.dispatch(WorkerMaster, &status(&writes[1])).is_err());
    assert!(fs.fs_dir.read().take_entries().is_empty());
    assert_eq!(fs.file_status("/cache/4").unwrap().id, known);
    assert!(fs.file_status("/cache/3").is_err());
    assert_eq!(balances(&fs), [m.block_size(), 42, m.block_size(), 42]);
}

#[test]
fn read_through_same_worker_shrink_and_out_of_order_publication() {
    use curvine_config::read_through_tuning::Limits;
    use curvine_proto::RtPublication::*;
    let (mut log, fs, m) = logged();
    let mut c = cluster_control(&fs, &m);
    let wide = Limits {
        revision: 1,
        global_writers: 8,
        worker_writers: 2,
        ..Default::default()
    };
    c.test_limits = Some(wide.clone().into());
    let mut pending = Vec::new();
    for id in 1..=8 {
        let q = prepared_request(&mut c, &fs, &m, id);
        assert_eq!(q.worker, (id as u32 - 1) % 4 + 1);
        assert_eq!(
            c.dispatch(WorkerMaster, &q).unwrap().prepare_pending,
            Some(true)
        );
        pending.push(q);
    }
    assert_eq!(balances(&fs), [m.block_size() * 2; 4]);
    let ninth = prepared_request(&mut c, &fs, &m, 9);
    assert_eq!(c.dispatch(WorkerMaster, &ninth), Err(Why::RtBusy));
    c.test_limits = Some(
        Limits {
            revision: 2,
            global_writers: 1,
            worker_writers: 1,
            ..Default::default()
        }
        .into(),
    );
    log.apply(&fs);
    let writes: Vec<_> = pending
        .into_iter()
        .map(|p| {
            let r = c.dispatch(WorkerMaster, &p).unwrap();
            receipt_for(p, r)
        })
        .collect();
    let mut crossed = writes[4].clone();
    crossed.receipt = writes[0].receipt.clone();
    assert!(c.dispatch(WorkerMaster, &crossed).is_err());
    let abort = RtControl {
        op: RtAbort as i32,
        ..status(&writes[0])
    };
    c.dispatch(WorkerMaster, &abort).unwrap();
    assert_eq!(c.dispatch(WorkerMaster, &ninth), Err(Why::RtBusy));
    assert!(fs.fs_dir.write().trial().unwrap().attempts.parallel());
    for i in (1..8).rev() {
        assert_eq!(
            c.dispatch(WorkerMaster, &writes[i]).unwrap().publication,
            Some(RtUnknown as i32)
        );
    }
    log.apply(&fs);
    c.reconcile();
    assert!(fs.file_status("/cache/1").is_err());
    for i in 2..=8 {
        assert!(fs.file_status(format!("/cache/{i}")).unwrap().is_complete);
    }
    assert_eq!(balances(&fs), [m.block_size() + 42, 84, 84, 84]);
    assert_eq!(
        c.dispatch(WorkerMaster, &ninth).unwrap().prepare_pending,
        Some(true)
    );
    c.dispatch(WorkerMaster, &abort).unwrap();
    log.apply(&fs);
    assert!(c.dispatch(WorkerMaster, &ninth).unwrap().block.is_some());
    assert_eq!(
        c.dispatch(WorkerMaster, &status(&writes[4]))
            .unwrap()
            .publication,
        Some(RtPublished as i32)
    );
}
