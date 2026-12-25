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

//! Explicit opt-in only. No change to the mounted wire representation.
use crate::MasterConf;
use curvine_model::{MountInfo, Provider};
use serde::{Deserialize, Serialize};

#[derive(Default, Clone, Copy, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReadPolicy {
    pub enabled: bool,
    pub immutable: bool,
    pub direct_ufs: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    Disabled,
    Direct,
    Proxy,
    MultiBlock,
}

#[derive(Clone)]
pub struct EligibleMount {
    mount: MountInfo,
    block: i64,
    fingerprint: String,
}

impl ReadPolicy {
    pub fn validate(
        self,
        mount: &MountInfo,
        limits: &MasterConf,
    ) -> Result<Option<EligibleMount>, &'static str> {
        if !self.enabled {
            return Ok(None);
        }
        let b = mount
            .block_size
            .ok_or("explicit mount block size required")?;
        if b <= 0 || b < limits.min_block_size || b >= limits.max_block_size || b > u32::MAX as i64
        {
            return Err("invalid mount block size");
        }
        if !self.immutable
            || !self.direct_ufs
            || !mount.auto_cache
            || mount.write_cache
            || !mount.is_read_only_cache_mode()
            || mount.bind_of.is_some()
            || mount.bind_sub_path.is_some()
            || mount.replicas != Some(1)
            || mount.provider != Some(Provider::Opendal)
            || !mount.cv_path.starts_with('/')
            || mount.ufs_path.is_empty()
        {
            return Err("read-through requires a dedicated immutable read-only mount");
        }
        Ok(Some(EligibleMount {
            mount: mount.clone(),
            block: b,
            fingerprint: mount.load_hint_fingerprint().map_err(|_| "invalid mount")?,
        }))
    }
}

impl EligibleMount {
    pub fn info(&self) -> &MountInfo {
        &self.mount
    }
    pub fn block_size(&self) -> i64 {
        self.block
    }
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    pub fn route(&self, length: i64, offset: i64, peer_supported: bool) -> Route {
        if length <= 0 || offset < 0 || offset >= length {
            Route::Direct
        } else if length > self.block {
            Route::MultiBlock
        } else if offset == 0 && peer_supported {
            Route::Proxy
        } else {
            Route::Direct
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::AccessMode;
    #[test]
    fn read_through_block_boundary_and_default_off() {
        let limits = MasterConf::default();
        let mut m = MountInfo {
            cv_path: "/cache".into(),
            ufs_path: "s3://bucket".into(),
            access_mode: AccessMode::ReadOnly,
            auto_cache: true,
            replicas: Some(1),
            provider: Some(Provider::Opendal),
            ..Default::default()
        };
        let mut policy: ReadPolicy = toml::from_str("").unwrap();
        assert!(policy.validate(&m, &limits).unwrap().is_none());
        policy = ReadPolicy {
            enabled: true,
            immutable: true,
            direct_ufs: true,
        };
        assert!(policy.validate(&m, &limits).is_err());
        for b in [1 << 20, 16 << 20] {
            m.block_size = Some(b);
            let v = policy.validate(&m, &limits).unwrap().unwrap();
            for (n, want) in [
                (0, Route::Direct),
                (-1, Route::Direct),
                (b - 1, Route::Proxy),
                (b, Route::Proxy),
                (b + 1, Route::MultiBlock),
            ] {
                assert_eq!(v.route(n, 0, true), want);
            }
            assert_eq!(v.route(b, 1, true), Route::Direct);
            assert_eq!(v.route(b, 0, false), Route::Direct);
        }
        m.write_cache = true;
        assert!(policy.validate(&m, &limits).is_err());
    }
}

/// Per-session counters. The Master timestamps receipt with its own clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct ReadLoad {
    pub sessions: usize,
    pub bytes: usize,
    pub full: bool,
}
