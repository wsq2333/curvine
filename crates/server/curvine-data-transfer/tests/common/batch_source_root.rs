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
fn concurrent_initialization_preserves_both_writers() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let url = format!("{url}%20-c%20statement_timeout%3D5000ms");
    let a = PostgresTransferStore::open(&url).unwrap();
    let b = PostgresTransferStore::open(&url).unwrap();
    let start = std::sync::Barrier::new(2);
    let configure = |store: &PostgresTransferStore, id: &str| {
        start.wait();
        assert!(store.configure(true).unwrap());
        submit(store, id).unwrap();
    };
    std::thread::scope(|scope| {
        scope.spawn(|| configure(&a, "first"));
        configure(&b, "second");
    });
    let mut db = admin_client(&url).unwrap();
    let rows: i64 = db
        .query_one(
            "select count(*) from transfer_load_runs where source_root='file:///root'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(rows, 2);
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
    assert!(s.configure(true).unwrap());
    submit(&s, "locked").unwrap();
    lock.rollback().unwrap();
    assert!(s.configure(true).unwrap());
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

// Retention and draining do not imply that new manifests are accepted.
#[test]
fn draining_a_legacy_queue_does_not_install_the_submission_cache() {
    use super::{transfer_job, TransferState, TransferStore};
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    let mut db = admin_client(&url).unwrap();
    assert!(!store.configure(false).unwrap());
    assert!(db
        .query_one("select to_regclass('transfer_load_runs') is null", &[])
        .unwrap()
        .get::<_, bool>(0));
    db.batch_execute(include_str!("../../src/transfer/postgres_batch_load.sql"))
        .unwrap();
    assert!(!store.configure(false).unwrap());
    db.batch_execute("update transfer_load_maintenance set summary_delay_ms=0")
        .unwrap();
    let cache_objects = |db: &mut postgres::Client| -> bool {
        db.query_one(
            "select exists(select 1 from pg_attribute where attrelid='transfer_load_runs'::regclass
                       and attname='source_root' and not attisdropped)
                   or to_regprocedure('transfer_load_set_source_root()') is not null
                   or exists(select 1 from pg_trigger where tgrelid='transfer_load_runs'::regclass
                       and tgname='transfer_load_source_root')",
            &[],
        )
        .unwrap()
        .get(0)
    };
    let writer = PostgresTransferStore::open(&url).unwrap();
    let id = submit(&writer, "pending").unwrap();
    assert!(store.configure(false).unwrap());
    assert!(!cache_objects(&mut db));
    assert!(store.advance(1).unwrap());
    let file = store.claim(60_000, 2, 1).unwrap().pop().unwrap();
    store.complete_files(vec![(file.job.job_id, 1024)]).unwrap();
    assert!(store.advance(1).unwrap());
    assert_eq!(
        store.batch_metadata(&id).unwrap().state,
        TransferState::Completed
    );
    assert!(store.configure(false).unwrap());
    assert!(!cache_objects(&mut db));
    store
        .create_or_get_by_request_id_checked(transfer_job("ordinary", "/elsewhere"))
        .unwrap();
    assert_eq!(
        store
            .acquire_runnable_transfer("standard", 60_000, 10, 1)
            .unwrap()
            .unwrap()
            .job_id,
        "job-ordinary"
    );

    assert!(store.configure(true).unwrap());
    assert!(cache_objects(&mut db));
    assert!(store.configure(false).unwrap());
    assert!(cache_objects(&mut db));
    // A peer that still accepts submissions must keep deriving source_root.
    let other = submit(&writer, "peer").unwrap();
    assert_eq!(
        db.query_one(
            "select source_root from transfer_load_runs where job_id=$1",
            &[&other]
        )
        .unwrap()
        .get::<_, String>(0),
        "file:///root"
    );
}
