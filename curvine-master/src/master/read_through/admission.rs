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

//! Leader-only admission. Never gate the completion of an existing write.
use crate::master::MasterMonitor;
use curvine_client_core::block::{read_through_metrics as rt, read_through_tuning::Tuning};
use curvine_config::read_through_tuning::Limits;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Safety stop is independent of operator pause and the pressure circuit.
pub(crate) enum FillHealth {
    Running = 0,
    WriterUnproven = 1,
    JournalDeadline = 2,
    ActivationFailed = 3,
    Halted = 4,
}

impl FillHealth {
    pub(crate) fn report(self) {
        rt::gauge("fill_halted", usize::from(!matches!(self, Self::Running)));
        rt::gauge("fill_halt_reason", self as usize);
    }
}

#[derive(Default)]
pub(super) struct Bucket {
    last: Option<Instant>,
    tokens: f64,
}

impl Bucket {
    fn take(&mut self, now: Instant, rate: usize) -> bool {
        if rate == 0 {
            return true;
        }
        // The first operation after startup or election must not require
        // a failed warm-up request. Do not issue an entire burst on election.
        if self.last.is_none() {
            self.tokens = 1.;
        }
        let elapsed = self
            .last
            .replace(now)
            .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64());
        let cap = (rate as f64 / 10.).max(1.);
        self.tokens = (self.tokens + elapsed * rate as f64).min(cap);
        if self.tokens < 1. {
            return false;
        }
        self.tokens -= 1.;
        true
    }

    pub(super) fn allow(
        &mut self,
        now: Instant,
        limits: &Limits,
        pressure: &AtomicBool,
        fill: bool,
    ) -> bool {
        if limits.pause_new || pressure.load(Relaxed) {
            rt::event(if limits.pause_new {
                "paused"
            } else {
                "overloaded"
            });
            return false;
        }
        if self.take(
            now,
            if fill {
                limits.fills_per_s
            } else {
                limits.grants_per_s
            },
        ) {
            return true;
        }
        rt::event(if fill { "fill_rate" } else { "grant_rate" });
        false
    }
}

// Two 32-bit counters in one atomic make a window cut indivisible. At
// the nearest-rank P99, over 1% beyond the threshold means a breach.
#[derive(Default)]
pub(crate) struct Samples {
    threshold: AtomicU64,
    counts: AtomicU64,
}
impl Samples {
    pub(crate) fn observe(&self, us: u64) {
        let limit = self.threshold.load(Relaxed);
        if limit != 0 {
            self.counts
                .fetch_add(1 + (((us > limit) as u64) << 32), Relaxed);
        }
    }
    fn window(&self, threshold: u64) -> Option<bool> {
        let old = self.threshold.swap(threshold, Relaxed);
        let pair = self.counts.swap(0, Relaxed);
        let n = pair & 0xffff_ffff;
        rt::gauge("rpc_samples", n as usize);
        rt::gauge("rpc_above_threshold", (pair >> 32) as usize);
        (old == threshold && n != 0).then_some((pair >> 32) * 100 > n)
    }
}

#[derive(Default)]
struct Circuit {
    last: usize,
    bad: usize,
    good: usize,
    tripped: bool,
}
impl Circuit {
    fn update(&mut self, c: &Limits, lag: usize, slow: Option<bool>) -> bool {
        let bad = lag >= c.raft_lag_entries || lag > self.last || slow == Some(true);
        self.last = lag;
        if bad {
            self.good = 0;
            self.bad = self.bad.saturating_add(1);
            if self.bad >= c.trip_windows {
                self.tripped = true;
            }
        } else {
            self.bad = 0;
            // Silence must not resume a tripped circuit.
            if slow.is_some() {
                self.good = self.good.saturating_add(1);
            } else {
                self.good = 0;
            }
            if self.good >= c.recover_windows {
                self.tripped = false;
            }
        }
        self.tripped
    }
}

// A sample belongs to the interval between two cuts. Never relabel the
// preceding interval with a new revision, even if its threshold is identical.
#[derive(Default)]
struct Window(Option<(u32, u64)>);

impl Window {
    fn cut(&mut self, revision: u32, term: u64, serving: bool, slow: Option<bool>) -> Option<bool> {
        let current = (serving && term != 0 && revision != 0).then_some((revision, term));
        let previous = std::mem::replace(&mut self.0, current);
        slow.filter(|_| current.is_some() && current == previous)
    }
}

pub(super) fn monitor(tuning: Tuning, pressure: &Arc<AtomicBool>, master: MasterMonitor) {
    let weak = Arc::downgrade(pressure);
    tokio::spawn(async move {
        let mut circuit = Circuit::default();
        let mut window = Window::default();
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let Some(pressure) = weak.upgrade() else {
                break;
            };
            rt::gauge("rpc_sample_valid", 0);
            let c = tuning.get();
            if c.revision == 0 {
                window = Window::default();
                continue;
            }
            let Ok(m) = crate::master::Master::get_metrics() else {
                window = Window::default();
                pressure.store(true, Relaxed);
                continue;
            };
            let lag = m
                .journal_committed
                .get()
                .saturating_sub(m.journal_applied.get())
                .max(0) as usize;
            let slow = m
                .rt_samples
                .window(c.rpc_baseline_us as u64 * c.rpc_factor_pct as u64 / 100);
            let term = master.term();
            let serving = master.is_serving() && master.term() == term;
            let slow = window.cut(c.revision, term, serving, slow);
            let stopped = circuit.update(&c, lag, slow);
            pressure.store(stopped, Relaxed);
            rt::gauge("overloaded", stopped as usize);
            rt::gauge("lag_entries", lag);
            if slow.is_some() {
                let end = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default();
                rt::gauge("rpc_window_revision", c.revision as usize);
                rt::gauge("rpc_window_term", term as usize);
                rt::gauge("rpc_window_end_unix_s", end.as_secs() as usize);
                rt::gauge("rpc_sample_valid", 1);
            }
        }
    });
}

#[test]
fn read_through_health_needs_two_matching_serving_cuts() {
    let mut window = Window::default();
    let healthy = Some(false);
    assert_eq!(window.cut(1, 0, true, healthy), None);
    assert_eq!(window.cut(1, 4, true, healthy), None);
    assert_eq!(window.cut(1, 4, true, healthy), healthy);
    // A concurrency-only edit must also fence the samples.
    assert_eq!(window.cut(2, 4, true, healthy), None);
    assert_eq!(window.cut(3, 4, true, healthy), None);
    assert_eq!(window.cut(3, 4, true, None), None);
    assert_eq!(window.cut(3, 4, true, Some(true)), Some(true));
    assert_eq!(window.cut(3, 5, true, healthy), None);
    assert_eq!(window.cut(3, 5, false, healthy), None);
    assert_eq!(window.cut(3, 5, true, healthy), None);
    assert_eq!(window.cut(3, 5, true, healthy), healthy);
}

#[test]
fn read_through_pressure_hysteresis_and_budget() {
    let c = Limits {
        grants_per_s: 10,
        trip_windows: 2,
        recover_windows: 2,
        ..Default::default()
    };
    let mut circuit = Circuit::default();
    assert!(!circuit.update(&c, 1, None));
    assert!(circuit.update(&c, 2, None));
    assert!(circuit.update(&c, 0, None));
    assert!(circuit.update(&c, 0, Some(false)));
    assert!(!circuit.update(&c, 0, Some(false)));
    let m = Samples::default();
    assert_eq!(m.window(100), None);
    for _ in 0..99 {
        m.observe(90);
    }
    m.observe(101);
    assert_eq!(m.window(100), Some(false));
    for _ in 0..2 {
        m.observe(120);
        circuit.update(&c, 0, m.window(100));
    }
    assert!(circuit.tripped);
    let now = Instant::now();
    let mut b = Bucket::default();
    assert!(b.take(now, 10));
    assert!(!b.take(now, 10));
    let later = now + Duration::from_secs(10);
    assert!(b.take(later, 10));
    assert!(!b.take(later, 10));
    assert!(!b.take(later, 500));
    assert!(!b.allow(later, &c, &AtomicBool::new(true), true));
}
