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

//! Run alone with --ignored --nocapture on a disposable database.
//! CURVINE_BENCH_DEPTHS and CURVINE_BENCH_CASES accept comma-separated subsets.
//! Set CURVINE_BENCH_VERSION to tag output, CURVINE_BENCH_INDEX=1 for the optional index.
use super::{
    admin_client, batch_manifest, test_store_url, transfer_job, Client, LoadBatchStore,
    PostgresTransferStore, TransferStore,
};
use std::time::Instant;

#[path = "batch_contention.rs"]
mod batch_contention;

const SLOTS: u64 = 16;
const SAMPLES: u64 = 5;

fn request(
    store: &PostgresTransferStore,
    id: &str,
    target: &str,
) -> curvine_error::FsResult<String> {
    let names = ["a", "b", "c", "d"].map(|n| format!("{id}-{n}"));
    let (mut job, mut files) = batch_manifest(id, &names.each_ref().map(String::as_str));
    let source = format!(
        "file:///root{}",
        target.strip_prefix("/cache").unwrap_or("")
    );
    job.created_at = if id == "seed" {
        1
    } else {
        curvine_runtime::common::LocalTime::mills() as i64
    };
    job.updated_at = job.created_at;
    job.source_path.clone_from(&source);
    job.target_path = target.into();
    job.command_json = job
        .command_json
        .replace("/cache", target)
        .replace("file:///root", &source);
    for (src, dst) in &mut files {
        *src = src.replacen("file:///root", &source, 1);
        *dst = dst.replacen("/cache", target, 1);
    }
    store.admit(job, files, 4, true).map(|j| j.job_id)
}

fn submit(store: &PostgresTransferStore, id: &str, target: &str) {
    request(store, id, target).unwrap();
}

fn seed(store: &PostgresTransferStore, db: &mut Client, depth: u64) {
    populate(store, db, depth, false, 0);
}

// Copy a real manifest. Keep its serialized metadata, replay bytes, run and file keys
// consistent. Pairs share a millisecond, so admission also exercises the ID tie-break.
fn populate(store: &PostgresTransferStore, db: &mut Client, depth: u64, tied: bool, history: u64) {
    db.batch_execute("update transfer_load_maintenance set summary_delay_ms=0")
        .unwrap();
    submit(store, "seed", "/cache");
    let active = depth + SLOTS - 1;
    let total = active + history;
    db.batch_execute(&format!(r#"
        create temp table copies as
          select job_id as original, job_id || '-' || n as id, 'seed' || n as name,
            case when {tied} then 1 else 1+n/2 end as ts,n>{active} as done
          from transfer_jobs cross join generate_series(1, {total}) n;
        insert into transfer_jobs (job_id,submitter,tenant,client_request_id,job_key,target_path,
             run_id,kind,state,owner,lease_epoch,lease_expire_at,cancel_requested,record_json,
             created_at,updated_at,spec_version,spec_blob)
         select id,submitter,tenant,replace(client_request_id,'seed',name),replace(job_key,'seed',name),
             target_path,run_id,kind,case when done then 6 else state end,
             case when done then '' else owner end,lease_epoch,case when done then 0 else lease_expire_at end,cancel_requested,
             (replace(replace(record_json,original,id),'seed',name)::jsonb ||
                jsonb_build_object('created_at',ts,'updated_at',ts) ||
                case when done then '{{"state":"Completed","owner":"","lease_expire_at":0}}'::jsonb
                    else '{{}}'::jsonb end)::text,ts,ts,spec_version,
             convert_to(replace(convert_from(spec_blob,'UTF8'),'seed',name),'UTF8')
         from copies join transfer_jobs on job_id=original;
        insert into transfer_load_runs(job_id,domain,template,next_check)
         select id,domain,(replace(replace(template,original,id),'seed',name)::jsonb ||
           jsonb_build_object('created_at',ts,'updated_at',ts))::text,
           case when done then 'infinity'::timestamptz else now() end
         from copies join transfer_load_runs on job_id=original;
        insert into transfer_load_pages(job_id,files,priority_at)
         select c.id,replace(replace(files::text,'seed',name),'batch-file-','batch-file-'||name||'-')::jsonb,priority_at
         from copies c join transfer_load_pages on job_id=original where not done;
        analyze transfer_jobs; analyze transfer_load_runs; analyze transfer_load_pages;"#)).unwrap();
    for _ in 0..SLOTS {
        assert!(store.advance(SLOTS).unwrap());
    }
    if std::env::var("CURVINE_BENCH_INDEX").as_deref() == Ok("1") {
        db.batch_execute(
            "create index transfer_jobs_batch_pending_order_idx on transfer_jobs
            (created_at,job_id) where state=1 and owner='curvine:batch-load'",
        )
        .unwrap();
        store.configure(true).unwrap();
    }
    db.batch_execute(
        "analyze transfer_jobs; analyze transfer_load_runs; analyze transfer_load_pages",
    )
    .unwrap();
    assert_eq!(snapshot(db), [depth, SLOTS, history, (depth + SLOTS) * 4]);
}

// Count attached and unconsumed files. No retention runs during this benchmark.
fn snapshot(db: &mut Client) -> [u64; 4] {
    let row = db
        .query_one(
            "select count(*) filter(where state=1),count(*) filter(where state in (2,3,4,5)),
        count(*) filter(where state=6),(select count(*) from transfer_load_files)+
        (select coalesce(sum(jsonb_array_length(files)),0) from transfer_load_pages)
        from transfer_jobs",
            &[],
        )
        .unwrap();
    [0, 1, 2, 3].map(|i| row.get::<_, i64>(i) as u64)
}

fn measure(case: &str, db: &mut Client, n: u64, work: impl FnOnce()) -> ([u64; 4], u64, u64) {
    let initial = snapshot(db);
    let before = curvine_metrics::Metrics::text_output().unwrap();
    let start = Instant::now();
    work();
    let elapsed = start.elapsed().as_micros();
    let after = curvine_metrics::Metrics::text_output().unwrap();
    let final_counts = snapshot(db);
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
    let checks = delta(r#"transfer_batch_items_count{kind="conflict_rows",operation="submit"}"#);
    let version = std::env::var("CURVINE_BENCH_VERSION").unwrap_or_else(|_| "local".into());
    eprintln!("batch version={version} case={case} n={n} start={initial:?} end={final_counts:?} us={elapsed} mean_us={} checks={checks} rows={rows}",elapsed/n as u128);
    for line in after
        .lines()
        .filter(|s| s.starts_with("transfer_batch_duration_us_count{"))
    {
        let key = line.split_whitespace().next().unwrap();
        let count = delta(key);
        let sum = delta(&key.replacen("_count", "_sum", 1));
        if let Some(mean) = sum.checked_div(count) {
            eprintln!("  {key} count={count} us={sum} mean_us={mean}");
        }
    }
    (final_counts, rows, checks)
}

fn run_case(case: &str, depth: u64) {
    let (url, _schema) = test_store_url().expect("set CURVINE_TRANSFER_POSTGRES_URL");
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    let history = if case == "history" { 100_000 } else { 0 };
    match case {
        "empty" => assert_eq!(snapshot(&mut db), [0; 4]),
        "ties" | "history" => populate(&store, &mut db, depth, case == "ties", history),
        _ => seed(&store, &mut db, depth),
    }
    let turnover = matches!(case, "mixed" | "turnover" | "ties" | "history" | "warmup");
    let reject = matches!(case, "domain" | "unknown" | "ordinary");
    if matches!(case, "domain" | "unknown") {
        let change = if case == "unknown" {
            "template=(template::jsonb-'source_path')::text"
        } else {
            "domain='different'"
        };
        assert_eq!(db.execute(&format!("update transfer_load_runs set {change} where job_id=
            (select job_id from transfer_jobs where state=1 order by created_at desc,job_id desc limit 1)"),&[]).unwrap(),1);
    }
    if case == "ordinary" {
        store
            .create_or_get_by_request_id_checked(transfer_job("regular", "/ordinary"))
            .unwrap();
    }
    let other = PostgresTransferStore::open(&url).unwrap();
    other.configure(true).unwrap();
    let start = snapshot(&mut db);
    let n = if reject { 1 } else { SAMPLES };
    let submit_count = if matches!(case, "same" | "disjoint" | "child" | "mixed") {
        n
    } else {
        0
    };
    let expected_ids: Vec<String> = if turnover {
        db.query(
            "select job_id from transfer_jobs where state=1 order by created_at,job_id limit 5",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect()
    } else {
        vec![]
    };
    let (end, rows, checks) = measure(case, &mut db, n, || {
        if reject {
            let target = if case == "ordinary" {
                "/ordinary/sub"
            } else {
                "/cache"
            };
            assert!(matches!(
                request(&store, case, target),
                Err(curvine_error::FsError::TransferTargetConflict(_))
            ));
        } else if turnover || case == "release" {
            std::thread::scope(|scope| {
                if case == "mixed" {
                    scope.spawn(|| {
                        for i in 0..n {
                            submit(&other, &format!("mixed-{i}"), "/cache");
                        }
                    });
                }
                for _ in 0..n {
                    let files = store.claim(60_000, 2, 4).unwrap();
                    assert_eq!(files.len(), 4);
                    let done = files.into_iter().map(|f| (f.job.job_id, 1024)).collect();
                    assert_eq!(store.complete_files(done).unwrap().len(), 4);
                    assert!(store.advance(SLOTS).unwrap());
                    if turnover {
                        assert!(store.advance(SLOTS).unwrap());
                    }
                }
            });
        } else {
            for i in 0..n {
                match case {
                    "empty" | "full" => assert!(!store.advance(SLOTS).unwrap()),
                    "same" => submit(&store, &format!("same-{i}"), "/cache"),
                    "disjoint" => submit(&store, &format!("other-{i}"), &format!("/other-{i}")),
                    "child" => submit(&store, &format!("child-{i}"), &format!("/cache/sub-{i}")),
                    _ => panic!("unknown case {case}"),
                }
            }
        }
    });
    assert_eq!(checks, submit_count + u64::from(reject));
    assert_eq!(
        rows,
        if case == "child" {
            (depth + SLOTS) * n
        } else {
            u64::from(reject)
        }
    );
    let admitted = if turnover { n } else { 0 };
    let completed = if turnover || case == "release" { n } else { 0 };
    assert_eq!(
        end,
        [
            start[0] + submit_count - admitted,
            start[1] + admitted - completed,
            start[2] + completed,
            start[3] + 4 * submit_count
        ]
    );
    if turnover {
        assert_eq!(
            db.query_one(
                "select count(*) from transfer_jobs where job_id=any($1) and state in (4,6)",
                &[&expected_ids]
            )
            .unwrap()
            .get::<_, i64>(0),
            n as i64
        );
    }
}

#[test]
#[ignore = "isolated PostgreSQL queue benchmark, run without concurrent metrics producers"]
fn deep_pending_queue() {
    let depths = std::env::var("CURVINE_BENCH_DEPTHS")
        .unwrap_or_else(|_| "0,300,1000,5000,10000,15000".into());
    let cases=std::env::var("CURVINE_BENCH_CASES").unwrap_or_else(|_|"empty,full,release,same,disjoint,child,domain,unknown,ordinary,turnover,mixed,ties,history".into());
    run_case("warmup", 10);
    let mut ran = false;
    for depth in depths.split(',').map(|s| s.parse::<u64>().unwrap()) {
        for case in cases.split(',') {
            if match case {
                "empty" | "release" => depth != 0,
                "domain" | "unknown" => depth == 0,
                "mixed" | "turnover" | "ties" => depth < SAMPLES,
                "history" => depth != 10_000,
                _ => false,
            } {
                continue;
            }
            run_case(case, depth);
            ran = true;
        }
    }
    assert!(ran, "no applicable scenarios");
}
