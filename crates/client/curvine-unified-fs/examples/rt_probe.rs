// Copyright 2026 Curvine Contributors
// SPDX-License-Identifier: Apache-2.0

//! Subprocess probe for curvine-tests/regression/read_through, no embedded cluster.
#![recursion_limit = "512"]
use curvine_client_core::block::read_through::ReadFailure;
use curvine_client_core::block::read_through_control::{Pair, Peer};
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_error::FsError;
use curvine_fs_api::{FileSystem, Path, Reader};
use curvine_model::{AccessMode, MountOptions, Provider, StorageType};
use curvine_proto::RtOp;
use curvine_runtime::runtime::RpcRuntime;
use curvine_unified_fs::{UnifiedFileSystem, UnifiedReader};
use std::sync::Arc;

struct Rejected {
    stage: &'static str,
    delivered: usize,
    reason: Option<ReadFailure>,
}

async fn read(client: &UnifiedFileSystem, path: &Path, expected: &[u8]) -> Result<(), Rejected> {
    let mut reader = Box::pin(client.open(path)).await.map_err(|_| Rejected {
        stage: "open",
        delivered: 0,
        reason: None,
    })?;
    let mut buf = vec![0; 128 << 10];
    let mut pos = 0;
    loop {
        let n = reader.read(&mut buf).await.map_err(|_| Rejected {
            stage: "read",
            delivered: pos,
            reason: match &reader {
                UnifiedReader::ReadThrough(r) => r.failure(),
                _ => None,
            },
        })?;
        if n == 0 {
            break;
        }
        for (idx, byte) in buf[..n].iter().enumerate() {
            assert_eq!(*byte, expected[pos + idx], "wrong content at {}", pos + idx);
        }
        pos += n;
    }
    reader.complete().await.map_err(|_| Rejected {
        stage: "complete",
        delivered: pos,
        reason: None,
    })?;
    assert_eq!(pos, expected.len());
    let proxy = match reader {
        UnifiedReader::ReadThrough(r) => r.proxy_bytes(),
        _ => 0,
    };
    println!("RT read {pos} {proxy}");
    Ok(())
}

fn main() -> CommonResult<()> {
    let args: Vec<_> = std::env::args().collect();
    let conf = ClusterConf::from(&args[1])?;
    let rt = Arc::new(conf.client_rpc_conf().create_runtime());
    let client = UnifiedFileSystem::with_rt(conf.clone(), rt.clone())?;
    let cv = client.cv();
    let path = Path::new(&args[3])?;
    let action = args[2].as_str();
    rt.block_on(async {
        match action {
            "mount" => {
                let endpoint: std::net::SocketAddr = args[4].parse()?;
                assert!(endpoint.ip().is_loopback());
                let opts = MountOptions::builder()
                    .provider(Provider::Opendal)
                    .replicas(1)
                    .storage_type(StorageType::Ssd)
                    .block_size(16 << 20)
                    .auto_cache(true)
                    .write_cache(false)
                    .access_mode(AccessMode::ReadOnly)
                    .add_property("s3.endpoint_url", format!("http://{endpoint}"))
                    .add_property("s3.region_name", "us-east-1")
                    .add_property("s3.force.path.style", "true")
                    .add_property("s3.credentials.access", "fixture")
                    .add_property("s3.credentials.secret", "fixture")
                    .add_property("s3.credentials.disable_config_load", "true")
                    .add_property("s3.credentials.disable_ec2_metadata", "true")
                    .build();
                cv.mount(
                    &Path::new(format!("s3://bucket{}", path.path()))?,
                    &path,
                    opts,
                )
                .await?;
                println!("RT mounted");
            }
            "online" => {
                let info = cv.get_filesystem_info().await?;
                let [worker] = &info.live_workers[..] else {
                    return Err("expected one worker".into());
                };
                assert_eq!(worker.address.rpc_port, u32::from(conf.worker.rpc_port));
                println!("RT online {}", worker.address.worker_id);
            }
            "identity" => {
                let mount = cv.get_mount_info(&path).await?.ok_or("missing mount")?;
                let fp = mount.load_hint_fingerprint()?;
                if let Some(cfg) = &conf.read_through_poc {
                    let m = cfg.resolve(&mount, &conf.master)?;
                    let peer = Peer::new(cfg, Pair::ClientMaster)?;
                    let snapshot = peer
                        .call(peer.request(RtOp::RtSnapshot, "", ""))
                        .await
                        .map_err(|_| "snapshot unavailable")?
                        .scope
                        .ok_or("missing scope")?;
                    assert_eq!(snapshot.mount_id, mount.mount_id);
                    assert_eq!(snapshot.fingerprint, fp);
                    assert_eq!(snapshot.block_size, m.block_size());
                    assert_ne!(snapshot.term, 0);
                }
                println!("RT identity {} {fp}", mount.mount_id);
            }
            "stat" => match cv.get_block_locations(&path).await {
                Err(FsError::FileNotFound(_)) => println!("RT absent"),
                Err(e) => return Err(e.into()),
                Ok(f) => {
                    assert!(f.status.is_complete);
                    let [block] = &f.block_locs[..] else {
                        return Err("expected one block".into());
                    };
                    let [addr] = &block.locs[..] else {
                        return Err("expected one replica".into());
                    };
                    assert_eq!(f.status.len, block.block.len);
                    println!(
                        "RT complete {} {} {} {}",
                        f.status.id, block.block.id, f.status.len, addr.worker_id
                    );
                }
            },
            "read" | "observe" => {
                let expected = std::fs::read(&args[5])?;
                assert_eq!(expected.len(), args[4].parse::<usize>()?);
                let start = std::time::Instant::now();
                let result = Box::pin(read(&client, &path, &expected)).await;
                if action == "observe" {
                    eprintln!(
                        "probe open-through-complete us={} ok={}",
                        start.elapsed().as_micros(),
                        result.is_ok()
                    );
                    if let Err(e) = result {
                        println!("RT rejected {} {} {:?}", e.stage, e.delivered, e.reason);
                    }
                    // Keep the SDK alive beyond the aggregation window and first RPC budget.
                    tokio::time::sleep(std::time::Duration::from_millis(2600)).await;
                } else {
                    result
                        .map_err(|e| format!("{} failed after {} bytes", e.stage, e.delivered))?;
                }
            }
            _ => return Err("unsupported action".into()),
        }
        Ok(())
    })
}
