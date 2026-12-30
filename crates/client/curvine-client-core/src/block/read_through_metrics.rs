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

//! Fixed-cardinality instrumentation shared by both private endpoints.
use curvine_metrics::{CounterVec, GaugeVec, HistogramVec, Metrics};
use std::{sync::LazyLock, time::Instant};

static EVENTS: LazyLock<CounterVec> = LazyLock::new(|| {
    Metrics::new_counter_vec(
        "read_through_events_total",
        "Read-through decisions",
        &["reason"],
    )
    .unwrap()
});
static STATE: LazyLock<GaugeVec> = LazyLock::new(|| {
    Metrics::new_gauge_vec(
        "read_through_state",
        "Read-through usage and effective limits",
        &["item"],
    )
    .unwrap()
});
static NODE: LazyLock<GaugeVec> = LazyLock::new(|| {
    Metrics::new_gauge_vec(
        "read_through_node_info",
        "Configured read-through node identity",
        &["role", "node_id"],
    )
    .unwrap()
});

/// Keep the full u64 Raft ID out of the floating-point sample value.
pub fn node(role: &'static str, id: u64) {
    NODE.with_label_values(&[role, &id.to_string()]).set(1);
}

static TIMES: LazyLock<HistogramVec> = LazyLock::new(|| {
    Metrics::new_histogram_vec(
        "read_through_duration_us",
        "Read-through elapsed microseconds",
        &["phase"],
    )
    .unwrap()
});

pub fn event(reason: &'static str) {
    EVENTS.with_label_values(&[reason]).inc();
}
pub fn gauge(item: &'static str, value: usize) {
    STATE.with_label_values(&[item]).set(value as i64);
}
pub struct Timer(&'static str, Instant);
pub fn timer(phase: &'static str) -> Timer {
    Timer(phase, Instant::now())
}
impl Drop for Timer {
    fn drop(&mut self) {
        TIMES
            .with_label_values(&[self.0])
            .observe(self.1.elapsed().as_micros() as f64);
    }
}
