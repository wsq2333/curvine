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

use super::{
    admin_client, batch_manifest, test_store_url, transfer_job, AsyncPostgresWorker,
    LoadBatchStore, TransferState, TransferStore,
};

fn submit(s: &impl LoadBatchStore, id: &str) -> curvine_error::FsResult<String> {
    let (job, files) = batch_manifest(id, &[id]);
    s.admit(job, files, 1, true).map(|j| j.job_id)
}

fn remove_cache(db: &mut postgres::Client) {
    db.batch_execute(
        "alter table transfer_load_runs drop column source_root cascade;
                      drop function transfer_load_set_source_root()",
    )
    .unwrap();
}

#[test]
fn missing_column_disables_cached_reads_without_replaying_the_write() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = AsyncPostgresWorker::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    remove_cache(&mut db);
    assert!(submit(&store, "lost").is_err());
    assert_eq!(store.count_active_transfers().unwrap(), 0);
    let first = submit(&store, "lost").unwrap();
    assert_eq!(submit(&store, "lost").unwrap(), first);
    assert_eq!(store.count_active_transfers().unwrap(), 1);
}

// Terminate only this test pool. The observer and other tests use distinct
// application names. Wait for the backends to exit before sending new work.
fn disconnect(db: &mut postgres::Client, name: &str) {
    let rows = db
        .query(
            "select pg_terminate_backend(pid) from pg_stat_activity
        where datname=current_database() and application_name=$1 and pid<>pg_backend_pid()",
            &[&name],
        )
        .unwrap();
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|r| r.get::<_, bool>(0)));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while db
        .query_opt(
            "select 1 from pg_stat_activity where application_name=$1 limit 1",
            &[&name],
        )
        .unwrap()
        .is_some()
    {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn reconnect_rechecks_restored_batch_schema_before_admission_and_submission() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let name = format!("batch-reconnect-{}", uuid::Uuid::new_v4());
    let s = AsyncPostgresWorker::open(&format!(
        "{url}%20-c%20statement_timeout%3D5000ms&application_name={name}"
    ))
    .unwrap();
    let mut db = admin_client(&url).unwrap();
    db.batch_execute(
        "create index transfer_jobs_batch_pending_order_idx on transfer_jobs
         (created_at,job_id) where state=1 and owner='curvine:batch-load'",
    )
    .unwrap();
    s.configure(true).unwrap();
    let id = submit(&s, "original").unwrap();

    // The promoted database has the required tables but predates the cache
    // and has one pending run without the reserved owner.
    remove_cache(&mut db);
    db.execute(
        "update transfer_jobs set owner='legacy' where job_id=$1",
        &[&id],
    )
    .unwrap();
    disconnect(&mut db, &name);
    s.create_or_get_by_request_id_checked(transfer_job("regular", "/other"))
        .unwrap();
    assert!(s.advance(1).unwrap());
    assert_eq!(s.batch_metadata(&id).unwrap().state, TransferState::Running);
    let accepted = submit(&s, "new").unwrap();
    assert_eq!(submit(&s, "new").unwrap(), accepted);
    assert!(db
        .query_one(
            "select to_regprocedure('transfer_load_set_source_root()') is null",
            &[]
        )
        .unwrap()
        .get::<_, bool>(0));

    s.configure(true).unwrap();
    let fresh = submit(&s, "fresh").unwrap();
    db.batch_execute("alter table transfer_load_runs disable trigger transfer_load_source_root")
        .unwrap();
    db.execute("update transfer_load_runs set template=replace(template,'file:///root','file:///different') where job_id=$1",&[&fresh]).unwrap();
    disconnect(&mut db, &name);
    assert!(matches!(
        submit(&s, "conflict"),
        Err(curvine_error::FsError::TransferTargetConflict(_))
    ));
    db.batch_execute("alter table transfer_load_runs enable trigger transfer_load_source_root")
        .unwrap();
    disconnect(&mut db, &name);
    assert!(matches!(
        submit(&s, "stale"),
        Err(curvine_error::FsError::TransferTargetConflict(_))
    ));
    db.execute("update transfer_load_runs set template=replace(template,'file:///different','file:///root') where job_id=$1",&[&fresh]).unwrap();
    disconnect(&mut db, &name);
    let repaired = submit(&s, "repaired").unwrap();
    assert_eq!(submit(&s, "repaired").unwrap(), repaired);
}
