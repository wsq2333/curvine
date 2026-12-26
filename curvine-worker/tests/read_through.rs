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

use curvine_client_core::block::read_through::{
    GrantedRead, ReadChannel, ReadFailure, WorkerConnection,
};
use curvine_config::{
    read_through::{EligibleMount, ReadObject, ReadPolicy},
    MasterConf,
};
use curvine_fs_api::{Path, Reader};
use curvine_model::{MountInfo, Provider};
use curvine_proto::{ReadThroughGrant, ReadThroughOutcome as Outcome};
use curvine_rpc::handler::RpcFrame;
use curvine_unified_fs::{
    read_probe::ProbeGate,
    read_through_reader::{ReadPlan, ReadThroughReader},
    UfsFileSystem,
};
use curvine_worker::read_through::{
    stream::{serve_one, Authorized},
    EndpointBudget, ReadBudget,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    time::Instant,
};

async fn pair() -> (RpcFrame, RpcFrame) {
    let l = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    pair_on(&l).await
}

async fn pair_on(l: &TcpListener) -> (RpcFrame, RpcFrame) {
    let (c, s) = tokio::join!(TcpStream::connect(l.local_addr().unwrap()), l.accept());
    let frame = |stream: TcpStream| {
        stream.set_nodelay(true).unwrap();
        RpcFrame::with_client(stream, 64 * 1024)
    };
    (frame(c.unwrap()), frame(s.unwrap().0))
}

async fn worker_pair() -> (WorkerConnection, RpcFrame) {
    let (client, peer) = pair().await;
    (
        WorkerConnection::fixture(client, &peer, 1, "local", 1),
        peer,
    )
}

fn fixture_grant(object: ReadObject) -> GrantedRead {
    GrantedRead::fixture(
        ReadThroughGrant {
            ticket: "probe".into(),
            worker: 1,
            session: "local".into(),
            term: 1,
        },
        object,
    )
}

fn policy(root: &str) -> EligibleMount {
    ReadPolicy {
        enabled: true,
        direct_ufs: true,
        immutable: true,
    }
    .validate(
        &MountInfo {
            cv_path: "/cache".into(),
            ufs_path: root.into(),
            mount_id: 1,
            auto_cache: true,
            block_size: Some(16 << 20),
            replicas: Some(1),
            provider: Some(Provider::Opendal),
            ..Default::default()
        },
        &MasterConf::default(),
    )
    .unwrap()
    .unwrap()
}

const FIXTURE: &str = "\"fixture\"";
fn plan(mount: EligibleMount, target: &str, length: i64, etag: &str) -> ReadPlan {
    ReadPlan {
        object: ReadObject::resolve(&mount, 1, target, length, etag).unwrap(),
        mount,
        generation: 1,
        peer_supported: true,
        probes: ProbeGate::new(16),
        acquire_timeout: Duration::from_secs(1),
    }
}

#[tokio::test]
async fn read_through_faults_preserve_exact_bytes_and_return_permits() {
    use curvine_rpc::handler::Frame;
    let root = std::env::temp_dir().join(curvine_runtime::common::Utils::uuid());
    std::fs::create_dir(&root).unwrap();
    let file = root.join("file");
    std::fs::write(&file, b"abcdefghijkl").unwrap();
    let uri = format!("file://{}", root.display());
    let path = Path::new(format!("{uri}/file")).unwrap();
    let fs = UfsFileSystem::new(&path, Default::default(), None).unwrap();
    let worker = Arc::new(ReadBudget::new(1, 4).unwrap());
    for case in [
        "hit",
        "stale",
        "bypass",
        "disconnect",
        "seek",
        "deny",
        "stall",
        "idle",
        "cancel",
        "full",
        "bad-version",
        "close",
        "short",
        "eof",
    ] {
        let occupied = (case == "full").then(|| worker.try_enter(4).unwrap());
        let (c, mut s) = worker_pair().await;
        let budget = EndpointBudget::new(worker.clone(), 1, 4).unwrap();
        let upstream = fs.open_ufs(&path).await.unwrap();
        let mount = policy(&uri);
        let task = tokio::spawn(async move {
            if case == "disconnect" {
                let req = s.receive().await.unwrap();
                let msg = curvine_rpc::message::MessageBuilder::success_with_header(
                    &req,
                    curvine_proto::ReadThroughFrame {
                        outcome: Outcome::RtAccepted as i32,
                        offset: 0,
                        eof: false,
                        version: Some(FIXTURE.into()),
                    },
                )
                .data(curvine_io::DataSlice::Bytes(bytes::Bytes::from_static(
                    b"abcd",
                )))
                .build();
                s.send(msg).await.unwrap();
                return Ok(());
            }
            serve_one(
                &mut s,
                &budget,
                if case == "idle" {
                    Duration::from_millis(100)
                } else {
                    Duration::from_secs(1)
                },
                Duration::from_secs(2),
                |_| async move {
                    assert_ne!(case, "full", "must reject before touching UFS");
                    match case {
                        "deny" => return Err(Outcome::RtDenied),
                        "hit" => return Err(Outcome::RtHit),
                        "stale" => return Err(Outcome::RtStale),
                        "bypass" => return Err(Outcome::RtBypass),
                        _ => (),
                    }
                    if case == "cancel" {
                        std::future::pending::<()>().await;
                    }
                    if case == "stall" {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                    }
                    let length = if case == "short" { 13 } else { 12 };
                    let etag = if case == "bad-version" {
                        "\"v2\""
                    } else {
                        FIXTURE
                    };
                    let object =
                        ReadObject::resolve(&mount, 1, "/cache/file", length, etag).unwrap();
                    Authorized::bind(&mount, 1, object, upstream, ())
                },
            )
            .await
        });
        let direct = fs.open_ufs(&path).await.unwrap();
        let p = plan(policy(&uri), "/cache/file", 12, FIXTURE);
        let ch = ReadChannel::new(
            c,
            fixture_grant(p.object.clone()),
            4,
            if case == "stall" {
                Duration::from_millis(10)
            } else {
                Duration::from_secs(1)
            },
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap();
        let mut r = ReadThroughReader::new(direct, p, async move { Ok(ch) });
        match case {
            "hit" | "stale" | "deny" | "bad-version" | "short" => {
                assert!(r.fuse_read(0, 4).await.is_err());
                let expected = match case {
                    "hit" => ReadFailure::Hit,
                    "stale" => ReadFailure::Stale,
                    _ => ReadFailure::Denied,
                };
                assert_eq!(r.failure(), Some(expected));
                assert!(r.fuse_read(4, 4).await.is_err());
                assert_eq!(r.proxy_bytes(), 0);
            }
            "cancel" => {
                let result =
                    tokio::time::timeout(Duration::from_millis(30), r.fuse_read(0, 4)).await;
                assert!(result.is_err());
                assert!(r.fuse_read(0, 4).await.is_err());
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                assert_eq!(worker.load().sessions, 0);
                assert_eq!(worker.load().bytes, 0);
                continue;
            }
            "idle" => {
                assert_eq!(r.fuse_read(0, 2).await.unwrap()[0].as_slice(), b"ab");
                tokio::time::timeout(Duration::from_secs(2), async {
                    while !task.is_finished() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .unwrap();
                assert_eq!(worker.load().sessions, 0);
                let chunks = r.fuse_read(2, 10).await.unwrap();
                let data: Vec<_> = chunks.iter().flat_map(|v| v.as_slice()).copied().collect();
                assert_eq!(data, b"cdefghijkl");
                assert_eq!(r.proxy_bytes(), 4);
            }
            "seek" | "close" => {
                assert_eq!(r.fuse_read(0, 2).await.unwrap()[0].as_slice(), b"ab");
                if case == "seek" {
                    assert_eq!(r.fuse_read(6, 3).await.unwrap()[0].as_slice(), b"ghi");
                }
            }
            _ => {
                let chunks = r.fuse_read(0, 12).await.unwrap();
                let actual: Vec<_> = chunks.iter().flat_map(|v| v.as_slice()).copied().collect();
                assert_eq!(actual, b"abcdefghijkl");
                assert_eq!(
                    r.proxy_bytes(),
                    match case {
                        "stall" | "full" | "bypass" => 0,
                        "disconnect" => 4,
                        _ => 12,
                    }
                );
            }
        }
        r.complete().await.unwrap();
        drop(r);
        drop(occupied);
        let result = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
        if matches!(case, "close" | "eof" | "short" | "deny" | "full") {
            result.unwrap()
        }
        assert_eq!(worker.load().sessions, 0);
        assert_eq!(worker.load().bytes, 0);
    }
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(root).unwrap();
}

#[path = "read_through/throughput.rs"]
mod throughput;

#[tokio::test]
async fn read_through_does_not_send_tickets_to_unverified_or_replaced_peers() {
    use curvine_rpc::handler::Frame;
    let p = plan(policy("s3://bucket"), "/cache/a", 12, FIXTURE);
    for identity in [
        None,
        Some((2, "local", 1)),
        Some((1, "next", 1)),
        Some((1, "local", 2)),
        Some((1, "", 1)),
    ] {
        let (c, mut s) = pair().await;
        let connection = match identity {
            Some((worker, session, term)) => {
                WorkerConnection::fixture(c, &s, worker, session, term)
            }
            None => WorkerConnection::unverified(c),
        };
        let timeout = Duration::from_secs(1);
        let result = ReadChannel::new(
            connection,
            fixture_grant(p.object.clone()),
            4,
            timeout,
            Instant::now() + timeout,
        );
        assert!(matches!(result, Err(ReadFailure::Denied)));
        // No header or ticket byte can have crossed the connection.
        let mut byte = [0u8; 1];
        let n = tokio::time::timeout(timeout, s.io_mut().peek(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0);
    }
    let (c, mut peer) = worker_pair().await;
    let task = tokio::spawn(async move {
        let req = peer.receive().await.unwrap();
        let command = req
            .parse_header::<curvine_proto::ReadThroughCommand>()
            .unwrap();
        assert_eq!(command.ticket.as_deref(), Some("probe"));
        let msg = curvine_rpc::message::MessageBuilder::success_with_header(
            &req,
            curvine_proto::ReadThroughFrame {
                outcome: Outcome::RtAccepted as i32,
                offset: 0,
                eof: true,
                version: Some(FIXTURE.into()),
            },
        )
        .data(curvine_io::DataSlice::Bytes(bytes::Bytes::from_static(
            b"abcdefghijkl",
        )))
        .build();
        peer.send(msg).await.unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(peer.io_mut().peek(&mut byte).await.unwrap(), 0);
    });
    let timeout = Duration::from_secs(2);
    let mut ch = ReadChannel::new(
        c,
        fixture_grant(p.object.clone()),
        12,
        timeout,
        Instant::now() + timeout,
    )
    .unwrap();
    assert_eq!(ch.next_frame().await.unwrap().as_slice(), b"abcdefghijkl");
    let reused = ch.into_idle().unwrap();
    let next = GrantedRead::fixture(
        ReadThroughGrant {
            ticket: "new".into(),
            worker: 1,
            session: "next".into(),
            term: 1,
        },
        p.object,
    );
    assert!(matches!(
        ReadChannel::new(reused, next, 12, timeout, Instant::now() + timeout),
        Err(ReadFailure::Denied)
    ));
    tokio::time::timeout(timeout, task).await.unwrap().unwrap();
}
