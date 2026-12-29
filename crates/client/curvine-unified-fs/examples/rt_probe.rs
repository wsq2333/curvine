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

// Only the probe owns the unconsumed grant. Files used for coordination are
// empty and live under the per-process scratch directory.
async fn hold_grant(
    client: &UnifiedFileSystem,
    conf: &ClusterConf,
    path: &Path,
    expiry_control: bool,
) -> CommonResult<()> {
    use curvine_client_core::block::{
        read_through::{acquire, ReadChannel, WorkerConnection},
        read_through_control::{binding, request_id, IDLE, LIFE},
    };
    use curvine_config::read_through::PinnedSource;
    use curvine_proto::{AcquireReadThroughRequest, READ_THROUGH_MAX_FRAME};
    use curvine_rpc::read_through_auth::Key;
    use curvine_unified_fs::read_through_source::ReadThroughSource;
    use std::io::ErrorKind;
    use tokio::net::TcpStream;
    use tokio::time::{sleep, timeout, timeout_at, Duration, Instant};

    let cfg = conf.read_through_poc.as_ref().ok_or("no PoC config")?;
    if !cfg.master_addr.ip().is_loopback() || !cfg.worker_addr.ip().is_loopback() {
        return Err("expected isolated endpoints".into());
    }
    let cv = client.cv();
    let master = Peer::new(cfg, Pair::ClientMaster)?;
    let worker = Peer::new(cfg, Pair::ClientWorker)?;
    let key = Key::load(&cfg.key_dir, Pair::ClientWorker)?;
    let scope = || async {
        let miss = master
            .call(master.request(RtOp::RtSnapshot, "", ""))
            .await
            .map_err(|_| "snapshot unavailable")?
            .scope
            .ok_or("missing scope")?;
        let info = cv.get_filesystem_info().await?;
        let [live] = &info.live_workers[..] else {
            return Err("expected one worker".into());
        };
        if live.address.worker_id != cfg.worker_id || live.worker_session_id.is_empty() {
            return Err("no live session".into());
        }
        let context = binding(cfg.worker_id, miss.term, &live.worker_session_id);
        CommonResult::Ok((miss, context))
    };
    let (miss, old) = scope().await?;
    let mount = cv
        .get_mount_info(&Path::new(&cfg.root)?)
        .await?
        .ok_or("missing mount")?;
    let source = ReadThroughSource::new(cfg.resolve(&mount, &conf.master)?, miss.generation)?;
    let object = source.open(path.path()).await?.object(path.path())?;
    let request = AcquireReadThroughRequest {
        miss,
        path: object.target().into(),
        length: object.length(),
        version: object.etag().into(),
        request_id: request_id(),
    };
    let start = Instant::now();
    let mut slot = Some(
        master
            .open(&[])
            .await
            .map_err(|_| "no control connection")?,
    );
    let grant = acquire(&mut slot, request, object)
        .await
        .map_err(|_| "no grant")?;
    drop(slot);
    // Both bindings must work before stopping anything. No Open frame yet.
    let key = &key;
    let authenticate = |context: Vec<u8>| async move {
        let stream = TcpStream::connect(cfg.worker_addr).await?;
        key.connect(stream, &context).await.map(drop)
    };
    timeout(IDLE, authenticate(old.clone())).await??;
    drop(
        timeout(IDLE, WorkerConnection::connect(&worker, &grant))
            .await?
            .map_err(|_| "pre-restart handshake failed")?,
    );
    std::fs::write("grant.ready", [])?;
    let deadline = start + LIFE;
    while !std::path::Path::new("grant.resume").exists() {
        if Instant::now() >= deadline {
            return Err("BLOCKED: grant expired while waiting".into());
        }
        sleep(Duration::from_millis(10)).await;
    }
    if expiry_control {
        sleep(LIFE + Duration::from_millis(100)).await;
    }
    let until = if expiry_control {
        Instant::now() + IDLE
    } else {
        deadline
    };
    let reason = timeout_at(until, async {
        // Wait for a real current-session handshake, not just an open port.
        let (_, current) = scope().await?;
        while !matches!(
            timeout(IDLE, authenticate(current.clone())).await,
            Ok(Ok(()))
        ) {
            sleep(Duration::from_millis(100)).await;
        }
        match WorkerConnection::connect(&worker, &grant).await {
            Err(ReadFailure::Denied) if current != old && !expiry_control => {
                // Peer::open maps every handshake I/O error to Denied. Check
                // the exact prior binding independently, preserving EOF.
                match authenticate(old).await {
                    Err(e) if e.kind() == ErrorKind::PermissionDenied => {
                        CommonResult::Ok("binding")
                    }
                    _ => Err("BLOCKED: no proof of binding rejection".into()),
                }
            }
            Ok(conn) => {
                let mut channel =
                    ReadChannel::new(conn, grant, READ_THROUGH_MAX_FRAME, IDLE, until)
                        .map_err(|_| "invalid old channel")?;
                match channel.next_frame().await {
                    Err(ReadFailure::Stale | ReadFailure::Denied) => Ok("claim"),
                    Ok(_) => Err("old grant delivered data".into()),
                    _ => Err("BLOCKED: no explicit claim rejection".into()),
                }
            }
            _ => Err("BLOCKED: no authenticated rejection".into()),
        }
    })
    .await??;
    let age = start.elapsed();
    if !expiry_control && age >= LIFE {
        return Err("BLOCKED: expired grant".into());
    }
    println!("RT refused {reason} {} 0", age.as_millis());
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
            "hold" | "expiry" => {
                Box::pin(hold_grant(&client, &conf, &path, action == "expiry")).await?;
            }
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
            "members" => {
                let info = cv.get_filesystem_info().await?;
                let entries = info
                    .live_workers
                    .iter()
                    .map(|w| format!("{}:{}", w.address.rpc_port, w.address.worker_id))
                    .collect::<Vec<_>>();
                println!("RT members {}", entries.join(" "));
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
            "offset" | "partial" => {
                let expected = std::fs::read(&args[4])?;
                let mut reader = Box::pin(client.open(&path)).await?;
                let start = if action == "offset" { 17 } else { 0 };
                if start != 0 {
                    reader.seek(start as i64).await?;
                }
                let mut buf = [0u8; 1024];
                let n = reader.read(&mut buf).await?;
                assert!(n > 0);
                assert_eq!(&buf[..n], &expected[start..start + n]);
                reader.complete().await?;
                println!("RT prefix {action}");
            }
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
