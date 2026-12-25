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

//! Independent read service. No worker listener is registered by this module.
use curvine_config::read_through::ReadLoad;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Default)]
pub struct LoadMeter {
    sessions: AtomicUsize,
    bytes: AtomicUsize,
}

impl LoadMeter {
    pub fn snapshot(&self, full: bool) -> ReadLoad {
        ReadLoad {
            sessions: self.sessions.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            full,
        }
    }
}
