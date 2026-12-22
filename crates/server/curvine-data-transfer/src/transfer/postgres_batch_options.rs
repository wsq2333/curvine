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

//! SQL choices belong to one pool. Never hold the state lock while querying
//! PostgreSQL. A replacement connection invalidates any in-flight decision.

use curvine_error::FsResult;
use parking_lot::Mutex;

#[derive(Clone, Copy)]
pub(super) enum Feature {
    Ordered,
    SourceRoot,
}

#[derive(Default, Clone, Copy, PartialEq)]
enum Choice {
    #[default]
    Disabled,
    Pending,
    Enabled,
    Fallback,
}

#[derive(Default)]
struct State {
    generation: u64,
    // A reconnect during configure invalidates the SQL decisions, but the
    // most recent successful configuration still determines eligibility.
    configuration: u64,
    choices: [Choice; 2],
    // Separate from choices: a stale probe can still be finishing after
    // invalidation. Other workers keep using the compatibility SQL.
    checking: [bool; 2],
}

#[derive(Default)]
pub(crate) struct BatchOptions(Mutex<State>);

impl BatchOptions {
    pub(super) fn configuring(&self) -> u64 {
        let mut state = self.0.lock();
        state.generation += 1;
        state.configuration = state.generation;
        state.choices = [Choice::Disabled; 2];
        state.generation
    }

    pub(super) fn configured(
        &self,
        generation: u64,
        ordered: Option<bool>,
        source_root: Option<bool>,
    ) {
        let mut state = self.0.lock();
        if generation != state.configuration {
            return;
        }
        state.choices = [ordered, source_root].map(|value| match value {
            None => Choice::Disabled,
            Some(_) if generation != state.generation => Choice::Pending,
            Some(true) => Choice::Enabled,
            Some(false) => Choice::Fallback,
        });
    }

    pub(crate) fn invalidate(&self) {
        let mut state = self.0.lock();
        state.generation += 1;
        for choice in &mut state.choices {
            if *choice != Choice::Disabled {
                *choice = Choice::Pending;
            }
        }
    }

    pub(super) fn enabled(&self, feature: Feature) -> Option<u64> {
        let state = self.0.lock();
        (state.choices[feature as usize] == Choice::Enabled).then_some(state.generation)
    }

    pub(super) fn disable_root(&self, generation: u64) {
        let mut state = self.0.lock();
        if state.generation == generation {
            state.choices[Feature::SourceRoot as usize] = Choice::Fallback;
        }
    }

    pub(super) fn recheck(
        &self,
        feature: Feature,
        check: impl FnOnce() -> FsResult<bool>,
    ) -> FsResult<()> {
        let index = feature as usize;
        let generation = {
            let mut state = self.0.lock();
            if state.choices[index] != Choice::Pending || state.checking[index] {
                return Ok(());
            }
            state.checking[index] = true;
            state.generation
        };
        let mut probe = Probe {
            pool: self,
            index,
            generation,
            enabled: false,
        };
        probe.enabled = check()?;
        Ok(())
    }
}

// Also release the single-probe slot on errors and worker unwind.
struct Probe<'a> {
    pool: &'a BatchOptions,
    index: usize,
    generation: u64,
    enabled: bool,
}

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        let mut state = self.pool.0.lock();
        state.checking[self.index] = false;
        if self.generation == state.generation {
            state.choices[self.index] = if self.enabled {
                Choice::Enabled
            } else {
                Choice::Fallback
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BatchOptions, Feature::*};
    use std::sync::Barrier;

    #[test]
    fn reconnect_fences_late_checks_and_keeps_queries_independent() {
        let pool = BatchOptions::default();
        pool.configured(pool.configuring(), Some(true), Some(true));
        let old = pool.enabled(SourceRoot).unwrap();
        pool.invalidate();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                pool.recheck(SourceRoot, || {
                    barrier.wait();
                    barrier.wait();
                    Ok(true)
                })
                .unwrap()
            });
            barrier.wait();
            pool.recheck(SourceRoot, || panic!("duplicate probe"))
                .unwrap();
            pool.invalidate();
            pool.recheck(SourceRoot, || panic!("old probe still running"))
                .unwrap();
            pool.recheck(Ordered, || Ok(true)).unwrap();
            barrier.wait();
        });
        assert!(pool.enabled(SourceRoot).is_none());
        assert!(pool.enabled(Ordered).is_some());
        pool.recheck(SourceRoot, || Ok(true)).unwrap();
        pool.disable_root(old);
        let current = pool.enabled(SourceRoot).unwrap();
        pool.disable_root(current);
        pool.recheck(SourceRoot, || panic!("no retry until reconnect"))
            .unwrap();
        assert!(pool.enabled(SourceRoot).is_none());
        assert!(pool.enabled(Ordered).is_some());
    }

    #[test]
    fn reconfiguration_cannot_enable_a_disabled_or_stale_query() {
        let pool = BatchOptions::default();
        pool.recheck(SourceRoot, || panic!("unconfigured")).unwrap();
        let first = pool.configuring();
        let second = pool.configuring();
        pool.invalidate();
        pool.configured(second, Some(true), None);
        pool.configured(first, Some(true), Some(true));
        assert!(pool.enabled(Ordered).is_none());
        pool.recheck(SourceRoot, || panic!("draining")).unwrap();
        let failed = pool.recheck(Ordered, || {
            Err(curvine_error::FsError::common("unavailable"))
        });
        assert!(failed.is_err());
        pool.invalidate();
        pool.recheck(Ordered, || Ok(true)).unwrap();
        assert!(pool.enabled(Ordered).is_some());
    }
}
