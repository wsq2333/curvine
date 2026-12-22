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

//! Run alone with --ignored --nocapture and CURVINE_TRANSFER_POSTGRES_URL
//! pointing at a disposable database. No Worker or object storage is involved.

use super::{
    admin_client, batch_manifest, test_store_url, Client, LoadBatchStore, PostgresTransferStore,
};
use std::time::Instant;

const SLOTS: u64 = 16;
const SAMPLES: usize = 5;

fn submit(store: &PostgresTransferStore, id: &str, target: &str) {
    let names = ["a", "b", "c", "d"].map(|n| format!("{id}-{n}"));
    let (mut job, mut files) = batch_manifest(id, &names.each_ref().map(String::as_str));
    job.target_path = target.into();
    job.command_json = job.command_json.replace("/cache", target);
    for (_, path) in &mut files {
        *path = path.replacen("/cache", target, 1);
    }
    store.admit(job, files, 4, true).unwrap();
}

// Clone a real four-file manifest instead of doing quadratic setup work through admit.
// Preserve the run prefix, independent request IDs, report keys and file targets.
fn seed(store: &PostgresTransferStore, db: &mut Client, depth: u64) {
    db.batch_execute("update transfer_load_maintenance set summary_delay_ms=0")
        .unwrap();
    submit(store, "seed", "/cache");
    db.batch_execute(&format!(
        "create temp table copies as
           select job_id as original, job_id || '-' || n as id, 'seed' || n as name
           from transfer_jobs cross join generate_series(1, {}) n;
         insert into transfer_jobs (job_id,submitter,tenant,client_request_id,job_key,target_path,
             run_id,kind,state,owner,lease_epoch,lease_expire_at,cancel_requested,record_json,
             created_at,updated_at,spec_version,spec_blob)
         select id,submitter,tenant,replace(client_request_id,'seed',name),replace(job_key,'seed',name),
             target_path,run_id,kind,state,owner,lease_epoch,lease_expire_at,cancel_requested,
             replace(replace(record_json,original,id),'seed',name),created_at,updated_at,spec_version,
             convert_to(replace(convert_from(spec_blob,'UTF8'),'seed',name),'UTF8')
         from copies join transfer_jobs on job_id=original;
         insert into transfer_load_runs(job_id,domain,template)
         select id,domain,replace(replace(template,original,id),'seed',name)
         from copies join transfer_load_runs on job_id=original;
         insert into transfer_load_pages(job_id,files,priority_at)
         select c.id,replace(replace(files::text,'seed',name),'batch-file-','batch-file-'||name||'-')::jsonb,priority_at
         from copies c join transfer_load_pages on job_id=original;
         analyze transfer_jobs; analyze transfer_load_runs; analyze transfer_load_pages;",
        depth + SLOTS - 1
    )).unwrap();
    for _ in 0..SLOTS {
        assert!(store.advance(SLOTS).unwrap());
    }
    let pending: i64 = db
        .query_one("select count(*) from transfer_jobs where state=1", &[])
        .unwrap()
        .get(0);
    assert_eq!(pending as u64, depth);
}

fn measure(depth: u64, case: &str, work: impl FnOnce()) {
    let before = curvine_metrics::Metrics::text_output().unwrap();
    let start = Instant::now();
    work();
    let elapsed = start.elapsed().as_micros();
    let after = curvine_metrics::Metrics::text_output().unwrap();
    let delta = |key: &str| {
        let read = |text: &str| {
            text.lines()
                .find_map(|line| line.strip_prefix(key))
                .map_or(0, |value| {
                    value.trim().parse::<f64>().unwrap().round() as u64
                })
        };
        read(&after) - read(&before)
    };
    let rows = delta(r#"transfer_batch_items_sum{kind="conflict_rows",operation="submit"}"#);
    eprintln!("batch depth={depth} case={case} us={elapsed} rows={rows}");
    for line in after
        .lines()
        .filter(|s| s.starts_with("transfer_batch_duration_us_count{"))
    {
        let key = line.split_whitespace().next().unwrap();
        let count = delta(key);
        if count > 0 {
            let sum = delta(&key.replacen("_count", "_sum", 1));
            eprintln!("  {key} count={count} us={sum}");
        }
    }
}

#[test]
#[ignore = "isolated PostgreSQL queue benchmark, run without concurrent metrics producers"]
fn deep_pending_queue() {
    for depth in [0, 300, 1_000, 5_000, 10_000, 15_000] {
        let (url, _schema) = test_store_url().expect("set CURVINE_TRANSFER_POSTGRES_URL");
        let store = PostgresTransferStore::open(&url).unwrap();
        store.configure(true).unwrap();
        let other = PostgresTransferStore::open(&url).unwrap();
        let mut db = admin_client(&url).unwrap();
        seed(&store, &mut db, depth);

        measure(depth, "full", || {
            for _ in 0..SAMPLES {
                assert!(!store.advance(SLOTS).unwrap());
            }
        });
        for (case, root) in [("same", "/cache"), ("disjoint", "/other")] {
            measure(depth, case, || {
                for n in 0..SAMPLES {
                    submit(&store, &format!("{case}-{n}"), root);
                }
            });
        }
        measure(depth, "conflict", || {
            let (mut job, files) = batch_manifest("conflict", &["a"]);
            job.tenant = "different".into();
            assert!(matches!(
                store.admit(job, files, 4, true),
                Err(curvine_error::FsError::TransferTargetConflict(_))
            ));
        });

        // Always start with 16 occupied slots. One tick releases a completed
        // run and the next admits a replacement. No simulated I/O delay.
        for mixed in [false, true] {
            measure(depth, if mixed { "mixed" } else { "turnover" }, || {
                std::thread::scope(|scope| {
                    if mixed {
                        scope.spawn(|| {
                            for n in 0..SAMPLES {
                                submit(&other, &format!("mixed-{n}"), "/cache");
                            }
                        });
                    }
                    for _ in 0..SAMPLES {
                        let files = store.claim(60_000, 2, 4).unwrap();
                        assert_eq!(files.len(), 4);
                        let done = files.into_iter().map(|f| (f.job.job_id, 1024)).collect();
                        assert_eq!(store.complete_files(done).unwrap().len(), 4);
                        assert!(store.advance(SLOTS).unwrap());
                        assert!(store.advance(SLOTS).unwrap());
                    }
                });
            });
        }
        let completed: i64 = db
            .query_one("select count(*) from transfer_jobs where state=6", &[])
            .unwrap()
            .get(0);
        assert_eq!(completed, (2 * SAMPLES) as i64);
    }
}
