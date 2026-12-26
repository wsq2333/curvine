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

fn setup() -> (MasterFilesystem, EligibleMount) {
    let fs = super::super::tests::test_fs_with_conf("fill", |_| {});
    fs.mkdir("/cache", true).unwrap();
    let info = MountInfo {
        mount_id: 9,
        cv_path: "/cache".into(),
        ufs_path: "s3://bucket/root".into(),
        provider: Some(Provider::Opendal),
        block_size: Some(1 << 20),
        replicas: Some(1),
        auto_cache: true,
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
    let generation = fs.fill_generation().unwrap();
    let term = fs.master_monitor.term();
    let v = ReadView {
        serving_term: Some(term),
        generation,
        mount,
        principal: Some("test"),
        target: "/cache/object",
        version: "\"v1\"",
        length: 42,
        cached: false,
        worker: 1,
        session: "s",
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
    fs.claim_fill(&v, &req).unwrap()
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
    let (fs, m) = setup();
    for id in 1..=3 {
        let a = claim(&fs, &m, id);
        fs.begin_stage(&a).unwrap();
        assert!(fs.abort_stage(&a).unwrap());
        assert!(!fs.abort_stage(&a).unwrap());
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
    }
    assert_eq!(fs.sweep_at(None, 64, 0).unwrap().waiting, 3);
    fs.fs_dir.write().fills = None;
    fs.enable_fill_trial(m.clone(), 4, Duration::from_secs(5))
        .unwrap();
    let first = fs.sweep_at(None, 1, i64::MAX).unwrap();
    assert_eq!(first.removed, 1);
    assert!(first.next.is_some());
    assert_eq!(fs.sweep_at(first.next, 64, i64::MAX).unwrap().removed, 2);
    assert_eq!(fs.sweep_at(None, 64, i64::MAX).unwrap().removed, 0);
    let a = claim(&fs, &m, 4);
    fs.begin_stage(&a).unwrap();
}
