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
    pub fn source_path(&self, target: &str) -> Option<curvine_fs_api::Path> {
        let m = self.info();
        let prefix = m.cv_path.trim_end_matches('/');
        let relative = target.strip_prefix(prefix)?.strip_prefix('/')?;
        if relative.split('/').any(|s| matches!(s, "" | "." | ".."))
            || relative.contains(['%', '?', '#', '\\', '\0'])
        {
            return None;
        }
        let path = curvine_fs_api::Path::new(target).ok()?;
        if path.full_path() != target {
            return None;
        }
        let source = m.get_ufs_path(&path).ok()?;
        // Path::new folds repeated slashes. Verify the mapping against
        // the original root and target before trusting the resulting URI.
        let root = m.ufs_path.strip_suffix('/').unwrap_or(&m.ufs_path);
        if source.full_path().strip_prefix(root)?.strip_prefix('/')? != relative {
            return None;
        }
        // OpenDAL trims the *whole* key, not each component. In particular
        // "prefix/ a" is valid while " a" would address another object.
        let key = source.path().strip_prefix('/')?;
        if key.trim() != key
            || key.split('/').any(|s| matches!(s, "" | "." | ".."))
            || key.contains(['%', '?', '#', '\\', '\0'])
        {
            return None;
        }
        Some(source)
    }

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

/// Immutable description of the object resolved by a trusted mount view.
/// This is not a bearer credential. The caller must verify authorization
/// and the current session independently before using it.
#[derive(Clone, PartialEq, Eq)]
pub struct ReadObject {
    target: String,
    source: String,
    mount_id: u32,
    fingerprint: String,
    generation: u64,
    length: i64,
    etag: String,
}

/// Opens only through the storage client created from this mount snapshot.
pub trait PinnedSource {
    type Reader: PinnedReader;
    fn origin(&self) -> (&EligibleMount, u64);
    fn open(
        &self,
        target: &str,
    ) -> impl std::future::Future<Output = curvine_error::FsResult<Self::Reader>>;
}

pub trait PinnedReader: curvine_fs_api::Reader {
    fn origin(&self) -> (&EligibleMount, u64);
    fn opened_etag(&self) -> Option<&str>;
}

impl ReadObject {
    pub fn resolve(
        mount: &EligibleMount,
        generation: u64,
        target: &str,
        length: i64,
        etag: &str,
    ) -> Option<Self> {
        let m = mount.info();
        if mount.route(length, 0, true) != Route::Proxy
            || !(3..=1024).contains(&etag.len())
            || !etag.starts_with('"')
            || !etag.ends_with('"')
            || !etag.as_bytes()[1..etag.len() - 1]
                .iter()
                .all(|b| matches!(b, 0x21 | 0x23..=0x7e))
        {
            return None;
        }
        let source = mount.source_path(target)?.clone_uri();
        Some(Self {
            target: target.into(),
            source,
            mount_id: m.mount_id,
            fingerprint: mount.fingerprint().into(),
            generation,
            length,
            etag: etag.into(),
        })
    }

    pub fn matches_mount(&self, mount: &EligibleMount) -> bool {
        self.mount_id == mount.info().mount_id && self.fingerprint == mount.fingerprint()
    }

    pub fn target(&self) -> &str {
        &self.target
    }
    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn length(&self) -> i64 {
        self.length
    }
    pub fn etag(&self) -> &str {
        &self.etag
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn mount_id(&self) -> u32 {
        self.mount_id
    }
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub fn matches(
        &self,
        mount: &EligibleMount,
        generation: u64,
        reader: &impl PinnedReader,
    ) -> bool {
        let (opened, epoch) = reader.origin();
        self.matches_mount(mount)
            && self.matches_mount(opened)
            && self.generation == generation
            && epoch == generation
            && reader.path().full_path() == self.source
            && reader.len() == self.length
            && reader.pos() == 0
            && reader.opened_etag() == Some(self.etag.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use curvine_model::AccessMode;
    #[test]
    fn read_through_key_preserves_the_mount_root() {
        let mut m = MountInfo {
            cv_path: "/cache".into(),
            auto_cache: true,
            replicas: Some(1),
            block_size: Some(1 << 20),
            provider: Some(Provider::Opendal),
            ..Default::default()
        };
        let policy = ReadPolicy {
            enabled: true,
            immutable: true,
            direct_ufs: true,
        };
        for (root, valid) in [
            ("s3://bucket/root", true),
            ("s3://bucket/root/", true),
            ("s3://bucket//root", false),
            ("s3://bucket/../root", false),
            ("s3://bucket/ root", false),
            ("s3://bucket/%2Froot", false),
        ] {
            m.ufs_path = root.into();
            let mount = policy
                .validate(&m, &MasterConf::default())
                .unwrap()
                .unwrap();
            let path = mount.source_path("/cache/ a");
            assert_eq!(path.is_some(), valid, "{root}");
            if let Some(p) = path {
                assert_eq!(p.full_path(), "s3://bucket/root/ a");
            }
        }
    }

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

use std::net::SocketAddr;

fn unset() -> SocketAddr {
    ([0, 0, 0, 0], 0).into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MasterEndpoint {
    pub id: u64,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerEndpoint {
    pub id: u32,
    pub rpc: SocketAddr,
    pub addr: SocketAddr,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Topology {
    pub cluster: String,
    pub masters: Vec<MasterEndpoint>,
    pub workers: Vec<WorkerEndpoint>,
}

impl Topology {
    pub fn validate(&self) -> bool {
        let mut ids = std::collections::HashSet::new();
        let mut addrs = std::collections::HashSet::new();
        let mut insert = |a: SocketAddr| {
            a.port() != 0 && !a.ip().is_unspecified() && !a.ip().is_multicast() && addrs.insert(a)
        };
        if self.cluster.is_empty()
            || self.cluster.len() > 128
            || self.masters.len() != 3
            || !(1..=64).contains(&self.workers.len())
            || !self
                .masters
                .iter()
                .all(|e| e.id != 0 && ids.insert(e.id) && insert(e.addr))
        {
            return false;
        }
        ids.clear();
        self.workers.iter().all(|w| {
            w.id != 0
                && ids.insert(u64::from(w.id))
                && w.addr.ip() == w.rpc.ip()
                && insert(w.addr)
                && insert(w.rpc)
        })
    }
    pub fn check_members(&self, conf: &crate::ClusterConf) -> bool {
        self.validate()
            && self.cluster == conf.cluster_id
            && conf.journal.enable
            && conf.journal.journal_addrs.len() == self.masters.len()
            && self.masters.iter().all(|m| {
                conf.journal.journal_addrs.iter().any(|p| {
                    p.id == m.id && p.hostname == m.addr.ip().to_string() && p.port != m.addr.port()
                })
            })
    }
}

// Explicit by presence. This is a single private mount, not a cluster default.
// Only paths to role-specific key files are configurable, never key material.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PocConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tuning_file: Option<std::path::PathBuf>,
    pub mount_id: u32,
    pub root: String,
    pub immutable: bool,
    pub direct_ufs: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<Topology>,
    #[serde(default)]
    pub worker_id: u32,
    #[serde(default = "unset")]
    pub master_addr: SocketAddr,
    #[serde(default = "unset")]
    pub worker_addr: SocketAddr,
    pub key_dir: std::path::PathBuf,
}

impl PocConfig {
    pub fn check(&self) -> Result<(), &'static str> {
        if self
            .tuning_file
            .as_ref()
            .is_some_and(|p| !p.is_absolute() || self.topology.is_none())
            || !self.immutable
            || !self.direct_ufs
            || self.mount_id == 0
            || !self.root.starts_with('/')
            || self.root[1..]
                .split('/')
                .any(|v| matches!(v, "" | "." | ".."))
            || !self.key_dir.is_absolute()
        {
            return Err("invalid read-through scope");
        }
        if let Some(t) = &self.topology {
            if self.worker_id != 0
                || self.master_addr != unset()
                || self.worker_addr != unset()
                || !t.validate()
            {
                return Err("invalid or mixed read-through topology");
            }
            return Ok(());
        }
        if self.worker_id == 0
            || self.worker_addr == self.master_addr
            || [self.master_addr, self.worker_addr]
                .iter()
                .any(|x| x.port() == 0 || x.ip().is_unspecified() || x.ip().is_multicast())
        {
            return Err("invalid read-through scope");
        }
        Ok(())
    }
    pub fn resolve(
        &self,
        m: &MountInfo,
        limits: &MasterConf,
    ) -> Result<EligibleMount, &'static str> {
        self.check()?;
        if m.mount_id != self.mount_id || m.cv_path != self.root {
            return Err("read-through mount changed");
        }
        ReadPolicy {
            enabled: true,
            immutable: self.immutable,
            direct_ufs: self.direct_ufs,
        }
        .validate(m, limits)?
        .ok_or("read-through disabled")
    }
}

#[test]
fn read_through_poc_is_explicit_and_scoped() {
    assert!(crate::ClusterConf::default().read_through_poc.is_none());
    let mut cfg = PocConfig {
        tuning_file: None,
        topology: None,
        mount_id: 1,
        root: "/cache".into(),
        immutable: true,
        direct_ufs: true,
        worker_id: 2,
        master_addr: "127.0.0.1:10240".parse().unwrap(),
        worker_addr: "127.0.0.1:10241".parse().unwrap(),
        key_dir: "/fixture".into(),
    };
    assert!(cfg.check().is_ok());
    cfg.immutable = false;
    assert!(cfg.check().is_err());
    cfg.immutable = true;
    cfg.root = "/cache/../other".into();
    assert!(cfg.check().is_err());
}

#[test]
fn read_through_topology_rejects_ambiguous_routes() {
    let mut t = Topology {
        cluster: "test".into(),
        masters: (1..=3)
            .map(|id| MasterEndpoint {
                id,
                addr: ([127, 0, 0, id as u8], 10240).into(),
            })
            .collect(),
        workers: vec![WorkerEndpoint {
            id: 7,
            rpc: ([127, 0, 0, 1], 8997).into(),
            addr: ([127, 0, 0, 1], 10241).into(),
        }],
    };
    assert!(t.validate());
    t.workers.push(t.workers[0].clone());
    assert!(!t.validate());
    t.workers.pop();
    t.workers[0].addr = t.masters[0].addr;
    assert!(!t.validate());
}
