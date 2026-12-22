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
    admin_client, batch_manifest, test_store_url, wait_for_blocked_client, AsyncPostgresWorker,
    LoadBatchStore, TransferState,
};

// Hold the relevant object only until the observer sees the actual query.
// The transaction lives inside scope so even a failed observation releases
// the lock before the worker is joined.
fn observe<T: Send>(
    url: &str,
    job: Option<&str>,
    operation: impl FnOnce() -> T + Send,
) -> (String, T) {
    let mut holder = admin_client(url).unwrap();
    let mut observer = admin_client(url).unwrap();
    std::thread::scope(|scope| {
        let mut tx = holder.transaction().unwrap();
        let pid = tx.query_one("select pg_backend_pid()", &[]).unwrap().get(0);
        if let Some(id) = job {
            tx.query_one(
                "select job_id from transfer_jobs where job_id=$1 for update",
                &[&id],
            )
            .unwrap();
        } else {
            tx.batch_execute("lock table transfer_load_runs in access exclusive mode")
                .unwrap();
        }
        let op = scope.spawn(operation);
        let blocked = wait_for_blocked_client(&mut observer, pid);
        let sql = observer
            .query_one(
                "select query from pg_stat_activity where pid=$1 and $2=any(pg_blocking_pids(pid))",
                &[&blocked, &pid],
            )
            .unwrap()
            .get(0);
        tx.rollback().unwrap();
        (sql, op.join().unwrap())
    })
}

fn check(url: &str, pool: &AsyncPostgresWorker, name: &str, ordered: bool, cached: bool) {
    let (job, files) = batch_manifest(name, &[name]);
    let (sql, result) = observe(url, None, || pool.admit(job, files, 1, true));
    let id = result.unwrap().job_id;
    assert!(
        sql.contains("r.template") && sql.contains("j.target_path"),
        "{sql}"
    );
    assert_eq!(sql.contains("r.source_root"), cached, "{sql}");

    let (sql, progress) = observe(url, Some(&id), || pool.advance(2));
    assert!(progress.unwrap());
    assert!(sql.contains("for update of j"), "{sql}");
    assert_eq!(
        sql.contains("j.owner='curvine:batch-load'"),
        ordered,
        "{sql}"
    );
    assert_eq!(
        pool.batch_metadata(&id).unwrap().state,
        TransferState::Running
    );
}

#[test]
fn pools_choose_admission_and_conflict_queries_independently() {
    let Some((a, _a)) = test_store_url() else {
        return;
    };
    let (b, _b) = test_store_url().unwrap();
    let open = |url: &str| {
        AsyncPostgresWorker::open(&format!("{url}%20-c%20statement_timeout%3D5000ms")).unwrap()
    };
    let left = open(&a);
    let right = open(&b);
    let mut first = admin_client(&a).unwrap();
    let mut second = admin_client(&b).unwrap();
    first
        .batch_execute(
            "create index transfer_jobs_batch_pending_order_idx on transfer_jobs
         (created_at,job_id) where state=1 and owner='curvine:batch-load'",
        )
        .unwrap();
    let disable = "alter table transfer_load_runs disable trigger transfer_load_source_root";
    left.configure(true).unwrap();
    right.configure(true).unwrap();
    second.batch_execute(disable).unwrap();
    right.configure(true).unwrap();
    check(&a, &left, "both", true, true);
    check(&b, &right, "neither", false, false);

    first.batch_execute(disable).unwrap();
    second
        .batch_execute("alter table transfer_load_runs enable trigger transfer_load_source_root")
        .unwrap();
    right.configure(true).unwrap();
    left.configure(true).unwrap();
    check(&b, &right, "cached", false, true);
    check(&a, &left, "ordered", true, false);
}
