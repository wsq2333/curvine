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
