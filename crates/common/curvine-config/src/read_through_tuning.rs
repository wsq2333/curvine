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

//! A complete document. Omission is an error, not an implicit reset.
use serde::{Deserialize, Serialize};

macro_rules! limits {
    ($($key:ident: $old:literal, $min:literal, $max:literal;)*) => {
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub struct Limits {
            pub cluster: String,
            pub mount_id: u32,
            pub revision: u32,
            pub pause_new: bool,
            $(pub $key: usize,)*
        }
        impl Default for Limits {
            fn default() -> Self {
                Self {
                    cluster: String::new(), mount_id: 0, revision: 0, pause_new: false,
                    $($key: $old,)*
                }
            }
        }
        impl Limits {
            pub fn parse(text: &str, cluster: &str, mount: u32) -> Result<Self, &'static str> {
                let next: Self = toml::from_str(text).map_err(|_| "invalid document")?;
                if next.cluster != cluster || next.mount_id != mount || next.revision == 0 {
                    return Err("scope or revision");
                }
                $(if !($min..=$max).contains(&next.$key) { return Err(concat!(stringify!($key), " outside ", stringify!($min), "..=", stringify!($max))); })*
                if next.worker_connections < next.worker_reads || next.done_records < next.global_writers {
                    return Err("incompatible limits");
                }
                Ok(next)
            }
            pub fn visit(&self, mut report: impl FnMut(&'static str, usize)) {
                report("pause_new", self.pause_new as usize);
                $(report(stringify!($key), self.$key);)*
            }
        }
    };
}
limits! {
    grants: 4096, 256, 131072;
    grant_ttl_s: 30, 30, 30;
    grant_mib: 128, 8, 512;
    fill_replays: 32768, 256, 131072;
    done_records: 4096, 256, 131072;
    grants_per_s: 0, 1, 5000;
    fills_per_s: 0, 1, 5000;
    global_writers: 4, 1, 128;
    worker_writers: 1, 1, 32;
    worker_reads: 8, 1, 128;
    read_mib: 8, 1, 256;
    fill_mib: 4, 1, 256;
    queue_frames: 4, 1, 16;
    worker_connections: 32, 8, 256;
    master_connections: 64, 32, 256;
    rpc_baseline_us: 0, 1, 60000000;
    rpc_factor_pct: 200, 110, 500;
    raft_lag_entries: 128, 1, 10000;
    trip_windows: 3, 1, 30;
    recover_windows: 6, 1, 30;
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn read_through_validates_complete_scoped_document() {
        let example = r#"cluster = "local-rt"
mount_id = 9
revision = 1
pause_new = false
grants = 65536
grant_ttl_s = 30
grant_mib = 128
fill_replays = 65536
done_records = 32768
grants_per_s = 500
fills_per_s = 300
global_writers = 32
worker_writers = 8
worker_reads = 32
read_mib = 32
fill_mib = 64
queue_frames = 8
worker_connections = 64
master_connections = 64
rpc_baseline_us = 5000
rpc_factor_pct = 200
raft_lag_entries = 128
trip_windows = 3
recover_windows = 6
"#;
        let parse = |s: &str| Limits::parse(s, "local-rt", 9);
        assert_eq!(parse(example).unwrap().worker_writers, 8);
        for bad in [
            "grant_ttl_s = 5",
            "grant_ttl_s = 29",
            "grant_ttl_s = 31",
            "grant_ttl_s = false",
            "worker_reads = 0",
            "unknown = 3",
            "worker_reads = 65",
            "mount_id = 10",
            "revision = 0",
        ] {
            let key = bad.split_once(' ').unwrap().0;
            let mut lines: Vec<_> = example.lines().filter(|l| !l.starts_with(key)).collect();
            assert!(parse(&lines.join("\n")).is_err() || key == "unknown");
            lines.push(bad);
            assert!(parse(&lines.join("\n")).is_err());
        }
    }
}
