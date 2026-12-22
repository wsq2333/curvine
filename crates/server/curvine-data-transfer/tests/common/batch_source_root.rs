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

use super::{admin_client, batch_manifest, test_store_url, LoadBatchStore, PostgresTransferStore};

fn submit(store: &PostgresTransferStore, name: &str) -> curvine_error::FsResult<String> {
    let (job, files) = batch_manifest(name, &[name]);
    store.admit(job, files, 1, true).map(|j| j.job_id)
}

fn conflict(store: &PostgresTransferStore, id: &str) {
    assert!(matches!(
        submit(store, id),
        Err(curvine_error::FsError::TransferTargetConflict(_))
    ));
}

#[test]
fn new_and_old_writers_follow_the_template_and_rollback() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let new = PostgresTransferStore::open(&url).unwrap();
    let old = PostgresTransferStore::open(&url).unwrap();
    new.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    let a = submit(&old, "old").unwrap();
    let b = submit(&new, "new").unwrap();
    let read = |db: &mut postgres::Client, id: &str| -> Option<String> {
        db.query_one(
            "select source_root from transfer_load_runs where job_id=$1",
            &[&id],
        )
        .unwrap()
        .get(0)
    };
    for id in [&a, &b] {
        assert_eq!(read(&mut db, id).as_deref(), Some("file:///root"));
    }
    db.execute(
        "update transfer_load_runs set source_root='bogus' where job_id=$1",
        &[&a],
    )
    .unwrap();
    assert_eq!(read(&mut db, &a).as_deref(), Some("file:///root"));
    let change="update transfer_load_runs set template=replace(template,'file:///root','file:///other') where job_id=$1";
    let mut tx = db.transaction().unwrap();
    tx.execute(change, &[&a]).unwrap();
    tx.rollback().unwrap();
    assert_eq!(read(&mut db, &a).as_deref(), Some("file:///root"));
    db.execute(change, &[&a]).unwrap();
    assert_eq!(read(&mut db, &a).as_deref(), Some("file:///other"));
    conflict(&new, "changed");
    assert_eq!(submit(&new, "old").unwrap(), a);
    db.execute("update transfer_load_runs set template=(template::jsonb-'source_path')::text where job_id=$1",&[&a]).unwrap();
    assert_eq!(read(&mut db, &a), None);
    conflict(&new, "missing");
}

#[test]
fn legacy_rows_and_failed_or_stale_migrations_use_the_template() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let s = PostgresTransferStore::open(&url).unwrap();
    s.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    db.batch_execute(
        "alter table transfer_load_runs drop column source_root cascade;
        drop function transfer_load_set_source_root()",
    )
    .unwrap();
    let old = PostgresTransferStore::open(&url).unwrap();
    let id = submit(&old, "old").unwrap();
    let mut lock = db.transaction().unwrap();
    lock.batch_execute("lock transfer_load_runs in access share mode")
        .unwrap();
    assert!(s.configure(false).unwrap());
    submit(&s, "locked").unwrap();
    lock.rollback().unwrap();
    assert!(s.configure(false).unwrap());
    assert_eq!(
        db.query_one(
            "select count(*) from transfer_load_runs where source_root is null",
            &[]
        )
        .unwrap()
        .get::<_, i64>(0),
        2
    );
    let fresh = submit(&s, "fresh").unwrap();
    db.batch_execute("alter table transfer_load_runs disable trigger transfer_load_source_root")
        .unwrap();
    let change="update transfer_load_runs set template=replace(template,'file:///root','file:///other') where job_id=$1";
    db.execute(change, &[&fresh]).unwrap();
    assert!(s.configure(true).unwrap());
    conflict(&s, "disabled");
    db.batch_execute("alter table transfer_load_runs enable trigger transfer_load_source_root")
        .unwrap();
    assert!(s.configure(true).unwrap());
    conflict(&s, "stale");
    db.execute("update transfer_load_runs set template=replace(template,'file:///other','file:///root') where job_id=$1",&[&fresh]).unwrap();
    assert!(s.configure(true).unwrap());
    submit(&s, "ready").unwrap();
    // A legacy NULL row remains authoritative even alongside fully populated rows.

    db.batch_execute("alter table transfer_load_runs disable trigger transfer_load_source_root")
        .unwrap();
    db.execute(change, &[&id]).unwrap();
    db.batch_execute("alter table transfer_load_runs enable trigger transfer_load_source_root")
        .unwrap();
    assert!(s.configure(true).unwrap());
    conflict(&s, "legacy");
}
