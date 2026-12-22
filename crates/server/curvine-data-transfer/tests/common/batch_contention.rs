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

//! One ignored test per process. CURVINE_BENCH_* defaults below. RATE is the
//! aggregate offered rate (0 = saturated), MODE is batch, ordinary or mixed.
//! The only simulated work is completion. No client transport or Worker I/O.

use super::super::{transfer_job, SchedulingPriority, TransferStore};
use super::{
    admin_client, batch_manifest, seed, test_store_url, Client, LoadBatchStore,
    PostgresTransferStore, SLOTS,
};
use curvine_model::{TransferState, TransferStateUpdate};
use std::collections::{HashSet, VecDeque};
use std::thread;
use std::time::{Duration, Instant};

fn setting<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(format!("CURVINE_BENCH_{key}")).map_or(default, |v| {
        v.parse().unwrap_or_else(|_| panic!("invalid {key}"))
    })
}

fn quantiles(values: &mut [u128]) -> [u128; 3] {
    values.sort_unstable();
    [50, 95, 99].map(|p| {
        values
            .get((values.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
            .unwrap_or_default()
    })
}

#[derive(Clone, Copy)]
struct Window {
    phase: &'static str,
    start: Instant,
    end: Instant,
    rate: f64,
    sessions: usize,
}

#[derive(Default)]
struct Replies {
    latencies: Vec<u128>,
    planned: usize,
    longest_gap: u128,
    outstanding: usize,
    rejected: usize,
    timeout: usize,
}

fn writer(store: &PostgresTransferStore, w: Window, id: usize) -> Replies {
    let mut result = Replies::default();
    let mut previous = w.start;
    let mut tick = id;
    let due = |tick: usize| w.start + Duration::from_secs_f64(tick as f64 / w.rate);
    if w.rate > 0.0 {
        let total = ((w.end - w.start).as_secs_f64() * w.rate).ceil() as usize;
        result.planned = total.saturating_sub(id).div_ceil(w.sessions);
    }
    while Instant::now() < w.end {
        if w.rate > 0.0 {
            if due(tick) >= w.end {
                break;
            }
            thread::sleep(due(tick).saturating_duration_since(Instant::now()));
            if Instant::now() >= w.end {
                break;
            }
        } else if Instant::now() < w.start {
            thread::sleep(w.start.saturating_duration_since(Instant::now()));
        }
        let name = format!("{}-{id}-{tick}", w.phase);
        let names = ["a", "b", "c", "d"].map(|n| format!("{name}-{n}"));
        let (mut job, files) = batch_manifest(&name, &names.each_ref().map(String::as_str));
        job.created_at = curvine_runtime::common::LocalTime::mills() as i64;
        job.updated_at = job.created_at;
        let start = Instant::now();
        if start >= w.end {
            break;
        }
        let response = store.admit(job, files, 4, true);
        let finish = Instant::now();
        result.outstanding += usize::from(finish > w.end);
        result.longest_gap = result.longest_gap.max((finish - previous).as_micros());
        previous = finish;
        match response {
            Ok(_) => result.latencies.push((finish - start).as_micros()),
            Err(e) if e.to_string().to_lowercase().contains("timeout") => result.timeout += 1,
            Err(_) => result.rejected += 1,
        }
        tick += w.sessions;
        // Each connection owns a disjoint set of time slots. Never catch up.
        if w.rate > 0.0 {
            while due(tick) < finish && due(tick) < w.end {
                tick += w.sessions;
            }
        }
    }
    result.longest_gap = result
        .longest_gap
        .max(w.end.saturating_duration_since(previous).as_micros());
    result
}

fn counts(db: &mut Client) -> [i64; 4] {
    let r = db
        .query_one(
            "select count(*) filter(where state=1),count(*) filter(where state in (2,3,4,5)),
        count(*) filter(where state=6),count(*) from transfer_jobs",
            &[],
        )
        .unwrap();
    let a = [0, 1, 2, 3].map(|i| r.get(i));
    assert_eq!(a[0] + a[1] + a[2], a[3]);
    assert!(a[1] <= SLOTS as i64);
    a
}

// One real ordinary scheduler. Complete the simulated job as soon as it gets a lease.
fn ordinary(store: &PostgresTransferStore, w: Window) -> Vec<u128> {
    let mut times = vec![];
    let mut next = w.start;
    while next + Duration::from_millis(200) <= w.end && Instant::now() < w.end {
        thread::sleep(next.saturating_duration_since(Instant::now()));
        if Instant::now() >= w.end {
            break;
        }
        let id = format!("regular-{}-{}", w.phase, times.len());
        let job = transfer_job(&id, &format!("/{id}"));
        store
            .create_or_get_by_request_id_checked(job.clone())
            .unwrap();
        let queued = Instant::now();
        loop {
            let now = curvine_runtime::common::LocalTime::mills() as i64;
            if let Some(l) = store
                .acquire_runnable_transfer_with_priority(
                    "regular",
                    60_000,
                    now,
                    SLOTS,
                    SchedulingPriority::Admission,
                )
                .unwrap()
            {
                assert_eq!(l.job_id, job.job_id);
                times.push(queued.elapsed().as_micros());
                assert!(store
                    .update_transfer_state(TransferStateUpdate {
                        job_id: l.job_id,
                        run_id: l.run_id,
                        owner: l.owner,
                        lease_epoch: l.lease_epoch,
                        from_states: vec![TransferState::Planning],
                        to_state: TransferState::Completed,
                        message: String::new(),
                        now_ms: now + 1
                    })
                    .unwrap());
                break;
            }
            assert!(
                Instant::now() < w.end + Duration::from_secs(5),
                "ordinary job starved"
            );
            thread::sleep(Duration::from_millis(2));
        }
        next += Duration::from_millis(200);
        while next < Instant::now() {
            next += Duration::from_millis(200);
        }
    }
    times
}

fn active(db: &mut Client) -> HashSet<String> {
    let rows=db.query("select job_id from transfer_jobs where state in (2,3,4,5) and owner='curvine:batch-load'",&[]).unwrap();
    assert!(rows.len() <= SLOTS as usize);
    rows.into_iter().map(|r| r.get(0)).collect()
}

fn maintain(
    store: &PostgresTransferStore,
    db: &mut Client,
    w: Window,
    idle: Duration,
) -> Vec<u128> {
    let mut previous = active(db);
    let mut released = VecDeque::new();
    let mut refills = vec![];
    thread::sleep(w.start.saturating_duration_since(Instant::now()));
    while Instant::now() < w.end {
        let files = store.claim(60_000, 2, 4).unwrap();
        let claimed = files.len();
        if claimed > 0 {
            let done = files.into_iter().map(|f| (f.job.job_id, 1024)).collect();
            assert_eq!(store.complete_files(done).unwrap().len(), claimed);
        }
        let changed = store.advance(SLOTS).unwrap();
        if changed {
            // Sample after advance. A summary can release one slot while a different
            // run takes a previously released slot in the same tick.
            let current = active(db);
            let now = Instant::now();
            for _ in current.difference(&previous) {
                if let Some(t) = released.pop_front() {
                    refills.push(now.duration_since(t).as_micros());
                }
            }
            for _ in previous.difference(&current) {
                released.push_back(now);
            }
            previous = current;
        } else if claimed == 0 {
            if w.phase == "drain" && counts(db)[0..2] == [0, 0] {
                break;
            }
            thread::sleep(idle.min(w.end.saturating_duration_since(Instant::now())));
        }
    }
    refills
}

fn metrics(before: &str, completed: i64) {
    let after = curvine_metrics::Metrics::text_output().unwrap();
    let delta = |key: &str| {
        let read = |text: &str| {
            text.lines()
                .find_map(|s| s.strip_prefix(key))
                .map_or(0.0, |v| v.trim().parse::<f64>().unwrap())
        };
        read(&after) - read(before)
    };
    for op in ["advance", "submit"] {
        for phase in ["gate_wait", "gate_held"] {
            let mut count = 0.0;
            let mut us = 0.0;
            for outcome in ["ok", "empty", "error", "replay"] {
                let key = format!(
                    r#"transfer_batch_duration_us_count{{operation="{op}",phase="{phase}",result="{outcome}"}}"#
                );
                count += delta(&key);
                us += delta(&key.replace("_count", "_sum"));
            }
            let ratio = |n: f64, d: f64| {
                if d > 0.0 {
                    format!("{:.4}", n / d)
                } else {
                    "na".into()
                }
            };
            eprintln!("gate op={op} phase={phase} count={count} us={us:.1} mean_us={} us_per_completion={} seconds_per_1k={}",ratio(us,count),ratio(us,completed as f64),ratio(us/1000.0,completed as f64));
        }
    }
    let replay = delta(
        r#"transfer_batch_duration_us_count{operation="submit",phase="transaction",result="replay"}"#,
    );
    eprintln!("replay={replay}");
    assert_eq!(replay, 0.0);
}

#[test]
#[ignore = "run alone on a disposable PostgreSQL database with --nocapture"]
fn sustained_batch_admission() {
    let (url, _schema) = test_store_url().expect("set CURVINE_TRANSFER_POSTGRES_URL");
    let url = format!("{url}%20-c%20statement_timeout%3D5000ms");
    let mode = setting("MODE", String::from("batch"));
    assert!(matches!(mode.as_str(), "batch" | "ordinary" | "mixed"));
    let sessions = if mode == "ordinary" {
        0
    } else {
        setting("SESSIONS", 3usize)
    };
    assert!(matches!(sessions, 1 | 3) || mode == "ordinary");
    let depth = setting("DEPTH", 10_000u64);
    let rate = setting("RATE", 19.28f64);
    assert!(rate == 0.0 || (1.0..=10000.0).contains(&rate));
    let delay = setting("SUMMARY_MS", 0u64);
    let idle = Duration::from_millis(setting("IDLE_MS", if delay == 0 { 0 } else { 200 }));
    let mut db = admin_client(&url).unwrap();
    let open = || {
        let s = PostgresTransferStore::open(&url).unwrap();
        s.configure(true).unwrap();
        s
    };
    let store = open();
    if sessions > 0 {
        seed(&store, &mut db, depth);
        db.batch_execute(&format!(
            "update transfer_load_maintenance set summary_delay_ms={delay}"
        ))
        .unwrap();
    } else if setting("INDEX", 0) == 1 {
        db.batch_execute(
            "create index transfer_jobs_batch_pending_order_idx on transfer_jobs
          (created_at,job_id) where state=1 and owner='curvine:batch-load'",
        )
        .unwrap();
    }
    let tied: bool = db
        .query_one(
            "select count(distinct created_at)<=1 from transfer_jobs",
            &[],
        )
        .unwrap()
        .get(0);
    let version = setting("VERSION", String::from("local"));
    eprintln!("config version={version} mode={mode} sessions={sessions} rate={rate} tied={tied} summary_ms={delay} idle={idle:?}");
    let writers: Vec<_> = (0..sessions).map(|_| open()).collect();
    let regular = open();
    let mut observer = admin_client(&url).unwrap();
    for (phase, seconds) in [
        ("warm", setting("WARM", 10u64)),
        ("live", setting("SECONDS", 60)),
        ("drain", setting("DRAIN", 60)),
    ] {
        if seconds == 0 || (sessions == 0 && phase == "drain") {
            continue;
        }
        let initial = counts(&mut db);
        let before = curvine_metrics::Metrics::text_output().unwrap();
        let start = Instant::now() + Duration::from_millis(50);
        let w = Window {
            phase,
            start,
            end: start + Duration::from_secs(seconds),
            rate,
            sessions,
        };
        let mut sent = 0;
        let mut latencies = vec![];
        let mut regular_us = vec![];
        let mut errors = 0;
        let (mut refills, ended) = thread::scope(|scope| {
            let mut joins = vec![];
            let mut ordinary_join = None;
            if phase != "drain" {
                for (id, client) in writers.iter().enumerate() {
                    joins.push(scope.spawn(move || writer(client, w, id)));
                }
                if mode != "batch" {
                    ordinary_join = Some(scope.spawn(|| ordinary(&regular, w)));
                }
            }
            let maintenance = (sessions > 0).then(|| {
                scope.spawn(|| (maintain(&store, &mut observer, w, idle), Instant::now()))
            });
            for second in 1..seconds {
                let due = start + Duration::from_secs(second);
                thread::sleep(due.saturating_duration_since(Instant::now()));
                let sample = counts(&mut db);
                eprintln!(
                    "sample phase={phase} time_ms={} counts={sample:?}",
                    start.elapsed().as_millis()
                );
                if phase == "drain" && sample[..2] == [0, 0] {
                    break;
                }
            }
            for (id, join) in joins.into_iter().enumerate() {
                let mut r = join.join().unwrap();
                let ok = r.latencies.len();
                let actual = ok + r.rejected + r.timeout;
                let skipped = r.planned.saturating_sub(actual);
                sent += ok;
                errors += r.rejected + r.timeout;
                eprintln!("writer phase={phase} id={id} planned={} sent={actual} skipped={skipped} ok={ok} at_deadline={} timeout={} rejected={} max_gap_us={}",r.planned,r.outstanding,r.timeout,r.rejected,r.longest_gap);
                latencies.append(&mut r.latencies);
            }
            if let Some(j) = ordinary_join {
                regular_us = j.join().unwrap();
            }
            maintenance.map_or_else(|| (vec![], Instant::now()), |j| j.join().unwrap())
        });
        if phase != "drain" {
            thread::sleep(w.end.saturating_duration_since(Instant::now()));
        }
        let elapsed = if phase == "drain" {
            ended.duration_since(start)
        } else {
            start.elapsed()
        }
        .as_secs_f64();
        let end = counts(&mut db);
        let regular_done = regular_us.len() as i64;
        let completed = end[2] - initial[2] - regular_done;
        metrics(&before, completed);
        eprintln!("result phase={phase} elapsed={elapsed:.4} start={initial:?} end={end:?} accepted={sent} completed={completed} jobs_s={:.3} submit_us={:?} ordinary={regular_done} ordinary_s={:.3} queue_us={:?} refills={} refill_us={:?} drained={}",completed as f64/elapsed,quantiles(&mut latencies),regular_done as f64/elapsed,quantiles(&mut regular_us),refills.len(),quantiles(&mut refills),end[..2]==[0,0]);
        assert_eq!(errors, 0);
        assert_eq!(end[3] - initial[3], sent as i64 + regular_done);
        assert!(completed >= 0);
    }
    let retries: i64 = db
        .query_one(
            "select count(*) from transfer_load_files where tries>1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(retries, 0);
}
