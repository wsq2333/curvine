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

//! T10 preflight only. A: direct, B: real hint admission with isolated sink,
//! C: Acquire over RPC, trusted in-process claim and Worker data RPC.
//! The HTTP object fixture is local. There is no kernel mount or background Load.
use super::*;
use axum::{
    body::Body,
    http::{HeaderMap, Method, Response, Uri},
    Router,
};
use bytes::Bytes;
use curvine_client_core::block::read_through::acquire as request_grant;
use curvine_config::ClusterConf;
use curvine_master::read_through::{authority::ReadView, Grants};
use curvine_proto::{AcquireReadThroughRequest as Request, ReadThroughMiss};
use curvine_rpc::{handler::Frame, message::MessageBuilder};
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use curvine_unified_fs::UnifiedFileSystem;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering::Relaxed},
        Mutex,
    },
    time::Instant as Clock,
};

const TAG: &str = "\"v1\"";
const N: usize = 1 << 20;
const ROOT: &str = "s3://probe-bucket";
const TIMEOUT: Duration = Duration::from_secs(3);
type Book = Arc<Mutex<Grants>>;

#[derive(Default)]
struct Counts {
    head: AtomicUsize,
    get: AtomicUsize,
    conditioned: AtomicUsize,
    returned: AtomicUsize,
    offset: AtomicUsize,
    replaced: std::sync::atomic::AtomicBool,
}

async fn source(
    head_ms: u64,
    counts: Arc<Counts>,
    data: Bytes,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(move |method: Method, h: HeaderMap, uri: Uri| {
        let counts = counts.clone();
        let data = data.clone();
        async move {
            let idx: usize = uri.path().rsplit('/').next().unwrap().parse().unwrap();
            let current = if counts.replaced.load(Relaxed) {
                "\"v2\""
            } else {
                TAG
            };
            let mut response = Response::builder()
                .header("etag", current)
                .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .header("accept-ranges", "bytes");
            if method == Method::HEAD {
                counts.head.fetch_add(1, Relaxed);
                if head_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(head_ms)).await;
                }
                return response
                    .header("content-length", N)
                    .body(Body::empty())
                    .unwrap();
            }
            assert_eq!(method, Method::GET);
            counts.get.fetch_add(1, Relaxed);
            if h.get("if-match").is_some_and(|v| v == TAG) {
                counts.conditioned.fetch_add(1, Relaxed);
                match idx {
                    9998 => return response.status(403).body(Body::empty()).unwrap(),
                    9997 => {
                        return response
                            .status(200)
                            .header("content-length", 0)
                            .body(Body::empty())
                            .unwrap()
                    }
                    _ => (),
                }
                if idx == 9999 || current != TAG {
                    return response.status(412).body(Body::empty()).unwrap();
                }
            }
            tokio::time::sleep(Duration::from_millis(22)).await;
            let mut bounds = 0..N;
            if let Some(range) = h.get("range") {
                let (a, b) = range
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                bounds.start = a.parse().unwrap();
                if !b.is_empty() {
                    bounds.end = N.min(b.parse::<usize>().unwrap() + 1);
                }
                response = response.status(206).header(
                    "content-range",
                    format!("bytes {}-{}/{N}", bounds.start, bounds.end - 1),
                );
            }
            counts.returned.fetch_add(bounds.len(), Relaxed);
            counts.offset.store(bounds.start, Relaxed);
            let shift = idx % 251;
            response
                .header("content-length", bounds.len())
                .body(Body::from(
                    data.slice(bounds.start + shift..bounds.end + shift),
                ))
                .unwrap()
        }
    });
    (
        url,
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() }),
    )
}

fn mounted(url: &str) -> EligibleMount {
    let mut info = policy(ROOT).info().clone();
    info.properties = properties(url);
    eligible(info)
}
fn eligible(info: MountInfo) -> EligibleMount {
    ReadPolicy {
        enabled: true,
        immutable: true,
        direct_ufs: true,
    }
    .validate(&info, &MasterConf::default())
    .unwrap()
    .unwrap()
}
fn proxy(url: &str) -> ReadThroughSource {
    ReadThroughSource::new(mounted(url), 1).unwrap()
}

#[tokio::test]
async fn read_through_rejects_replaced_object_on_stream_and_resume() {
    let counts = Arc::new(Counts::default());
    let (url, http) = source(0, counts.clone(), Bytes::from(vec![0; N + 251])).await;
    let fs = proxy(&url);
    for pos in [0, 4096] {
        let mut r = fs.open("/cache/9999").await.unwrap();
        r.seek(pos).await.unwrap();
        assert!(r.async_read(Some(32)).await.is_err());
    }
    assert_eq!(counts.conditioned.load(Relaxed), 2);
    assert_eq!(counts.get.load(Relaxed), 2);
    http.abort();
}

fn request(mount: &EligibleMount, target: &str, request_id: u64) -> Request {
    Request {
        request_id,
        path: target.into(),
        length: N as i64,
        version: TAG.into(),
        miss: ReadThroughMiss {
            term: 1,
            generation: 1,
            mount_id: mount.info().mount_id,
            fingerprint: mount.fingerprint().into(),
            block_size: mount.block_size(),
        },
    }
}

#[tokio::test]
async fn read_through_checks_the_opened_object_on_both_sides() {
    let counts = Arc::new(Counts::default());
    let (url, http) = source(0, counts.clone(), Bytes::from(vec![0; N + 251])).await;
    let fs = proxy(&url);
    let mount = mounted(&url);
    let target = "/cache/1";
    let p = plan(mount.clone(), target, N as i64, TAG);
    for bad in ["", "v1", "W/\"v1\"", "*"] {
        assert!(ReadObject::resolve(&mount, 1, target, N as i64, bad).is_none());
    }
    let UfsFileSystem::Opendal(op) = UfsFileSystem::with_mount(mount.info()).unwrap() else {
        unreachable!()
    };
    assert!(op
        .open_read_through(&Path::new("s3://other/1").unwrap())
        .await
        .is_err());
    assert_eq!(counts.head.load(Relaxed), 0);
    let wrong = fs.open("/cache/2").await.unwrap();
    assert!(Authorized::bind(&mount, 1, p.object.clone(), wrong, ()).is_err());
    let mut fallback = ReadThroughReader::new(fs.open("/cache/2").await.unwrap(), p, async {
        panic!("wrong fallback must not acquire")
    });
    assert!(fallback.fuse_read(0, 1).await.is_err());
    let auth = view(&mount, target);
    let book = Arc::new(Mutex::new(Grants::new(8, TIMEOUT).unwrap()));
    let ticket = auth
        .acquire(
            &mut book.lock().unwrap(),
            Clock::now(),
            &request(&mount, target, 1),
        )
        .grant
        .unwrap()
        .ticket;
    counts.replaced.store(true, Relaxed);
    let obj = auth
        .claim(&mut book.lock().unwrap(), Clock::now(), &ticket)
        .unwrap();
    let lease = Release(book.clone(), ticket);
    let different = fs.open(target).await.unwrap();
    assert!(Authorized::bind(&mount, 1, obj, different, lease).is_err());
    assert_eq!(counts.get.load(Relaxed), 0);
    assert!(auth
        .acquire(
            &mut book.lock().unwrap(),
            Clock::now(),
            &request(&mount, target, 2)
        )
        .grant
        .is_some());
    http.abort();
}

#[tokio::test]
async fn read_through_disconnect_resumes_only_the_same_version() {
    for replaced in [false, true] {
        let counts = Arc::new(Counts::default());
        let mut data = vec![7; N + 251];
        data[1..13].copy_from_slice(b"abcdefghijkl");
        let (url, http) = source(0, counts.clone(), Bytes::from(data)).await;
        let fs = proxy(&url);
        let p = plan(mounted(&url), "/cache/1", N as i64, TAG);
        let direct = fs.open(p.object.target()).await.unwrap();
        let (c, mut s) = worker_pair().await;
        let task = tokio::spawn(async move {
            let req = s.receive().await.unwrap();
            let frame = curvine_proto::ReadThroughFrame {
                outcome: Outcome::RtAccepted as i32,
                offset: 0,
                eof: false,
                version: Some(TAG.into()),
            };
            s.send(
                MessageBuilder::success_with_header(&req, frame)
                    .data(curvine_io::DataSlice::Bytes(Bytes::from_static(b"abcd")))
                    .build(),
            )
            .await
            .unwrap();
        });
        let ch = ReadChannel::new(
            c,
            fixture_grant(p.object.clone()),
            4,
            TIMEOUT,
            Instant::now() + TIMEOUT,
        )
        .unwrap();
        let mut reader = ReadThroughReader::new(direct, p, async move { Ok(ch) });
        assert_eq!(reader.fuse_read(0, 4).await.unwrap()[0].as_slice(), b"abcd");
        task.await.unwrap();
        counts.replaced.store(replaced, Relaxed);
        if replaced {
            assert!(reader.fuse_read(4, 4).await.is_err());
            assert_eq!(reader.failure(), Some(ReadFailure::SourceChanged));
            assert!(reader.fuse_read(0, 4).await.is_err());
        } else {
            let resumed = reader.fuse_read(4, 8).await.unwrap();
            assert_eq!(
                resumed
                    .iter()
                    .flat_map(|v| v.as_slice())
                    .copied()
                    .collect::<Vec<_>>(),
                b"efghijkl"
            );
            assert_eq!(reader.failure(), None);
        }
        assert_eq!(reader.proxy_bytes(), 4);
        assert_eq!(counts.get.load(Relaxed), 1);
        assert_eq!(counts.conditioned.load(Relaxed), 1);
        http.abort();
    }
}

#[tokio::test]
async fn read_through_bad_reply_and_reconnect_do_not_bypass() {
    let counts = Arc::new(Counts::default());
    let (url, http) = source(0, counts.clone(), Bytes::from(vec![7; N + 251])).await;
    let fs = proxy(&url);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    for session in ["local", "restarted"] {
        let p = plan(mounted(&url), "/cache/1", N as i64, TAG);
        let direct = fs.open(p.object.target()).await.unwrap();
        let (frame, mut peer) = pair_on(&listener).await;
        let conn = WorkerConnection::fixture(frame, &peer, 1, session, 1);
        let grant = fixture_grant(p.object.clone());
        let server = tokio::spawn(async move {
            if session == "restarted" {
                let mut byte = [0];
                assert_eq!(peer.io_mut().peek(&mut byte).await.unwrap(), 0);
                return;
            }
            let msg = peer.receive().await.unwrap();
            let malformed = curvine_proto::ReadThroughFrame {
                outcome: Outcome::RtBypass as i32,
                offset: 4, // No bytes were delivered.
                version: None,
                eof: false,
            };
            peer.send(MessageBuilder::success_with_header(&msg, malformed).build())
                .await
                .unwrap();
        });
        let mut r = ReadThroughReader::new(direct, p, async move {
            ReadChannel::new(conn, grant, 4, TIMEOUT, Instant::now() + TIMEOUT)
        });
        assert!(r.fuse_read(0, 4).await.is_err());
        assert_eq!(
            r.failure(),
            Some(if session == "local" {
                ReadFailure::Invalid
            } else {
                ReadFailure::Denied
            })
        );
        assert!(r.fuse_read(4, 4).await.is_err());
        assert_eq!(counts.get.load(Relaxed), 0);
        tokio::time::timeout(TIMEOUT, server)
            .await
            .unwrap()
            .unwrap();
    }
    http.abort();
}

#[tokio::test]
async fn read_through_source_errors_are_terminal_over_rpc() {
    for (idx, reason) in [
        (9998, Some(ReadFailure::Denied)),
        (9999, Some(ReadFailure::SourceChanged)),
        (9997, Some(ReadFailure::SourceError)),
        (1, Some(ReadFailure::Denied)), // Same URI on a different endpoint.
        (2, Some(ReadFailure::Stale)),  // Old mount generation.
        (3, None),                      // Positive control, disconnect after four bytes.
    ] {
        let counts = Arc::new(Counts::default());
        let mut data = vec![7; N + 251];
        data[3..15].copy_from_slice(b"abcdefghijkl");
        let (url, http) = source(0, counts.clone(), Bytes::from(data)).await;
        let other = Arc::new(Counts::default());
        let (other_url, other_http) = source(0, other.clone(), Bytes::from(vec![8; N + 251])).await;
        let fs = match idx {
            1 => proxy(&other_url),
            2 => ReadThroughSource::new(mounted(&url), 0).unwrap(),
            _ => proxy(&url),
        };
        let mount = mounted(&url);
        let target = format!("/cache/{idx}");
        let direct = proxy(&url).open_for(&mount, 1, &target).await.unwrap();
        let p = ReadPlan {
            object: direct.object(&target).unwrap(),
            ..plan(mount.clone(), &target, N as i64, TAG)
        };
        let worker = Arc::new(ReadBudget::new(1, 4).unwrap());
        let budget = EndpointBudget::new(worker.clone(), 1, 4).unwrap();
        let (c, mut s) = worker_pair().await;
        let (m, mut master) = pair().await;
        let req = request(&mount, &target, 1);
        let server = tokio::spawn(async move {
            // Completed tickets remain in the replay table until expiry.
            // Reserve a second entry to test release of the *same path*.
            let book = Arc::new(Mutex::new(Grants::new(2, TIMEOUT).unwrap()));
            let auth = view(&mount, &target);
            let msg = master.receive().await.unwrap();
            let rpc_req = msg.parse_header::<Request>().unwrap();
            let reply = auth.acquire(&mut book.lock().unwrap(), Clock::now(), &rpc_req);
            master
                .send(MessageBuilder::success_with_header(&msg, reply).build())
                .await
                .unwrap();
            serve_one(&mut s, &budget, TIMEOUT, TIMEOUT, |ticket| async {
                let obj = auth.claim(&mut book.lock().unwrap(), Clock::now(), &ticket)?;
                let lease = Release(book.clone(), ticket);
                Authorized::open(&fs, obj, lease).await
            })
            .await
            .unwrap();
            assert_eq!(
                auth.acquire(&mut book.lock().unwrap(), Clock::now(), &rpc_req)
                    .outcome,
                Outcome::RtStale as i32
            );
            assert!(auth
                .acquire(
                    &mut book.lock().unwrap(),
                    Clock::now(),
                    &request(&mount, &target, 2)
                )
                .grant
                .is_some());
        });
        let object = p.object.clone();
        let mut r = ReadThroughReader::new(direct, p, async move {
            let grant = request_grant(&mut Some(m), req, object).await?;
            ReadChannel::new(c, grant, 4, TIMEOUT, Instant::now() + TIMEOUT)
        });
        if let Some(reason) = reason {
            assert!(r.fuse_read(0, 4).await.is_err());
            assert_eq!(r.failure(), Some(reason), "case {idx}");
            assert!(r.fuse_read(8, 4).await.is_err());
            server.await.unwrap();
            assert_eq!(r.proxy_bytes(), 0);
            let wrong_source = idx <= 2;
            assert_eq!(counts.head.load(Relaxed), if wrong_source { 1 } else { 2 });
            assert_eq!(counts.get.load(Relaxed), if wrong_source { 0 } else { 1 });
        } else {
            assert_eq!(r.fuse_read(0, 4).await.unwrap()[0].as_slice(), b"abcd");
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
            assert_eq!(r.fuse_read(4, 8).await.unwrap()[0].as_slice(), b"efghijkl");
            assert_eq!(r.proxy_bytes(), 4);
            assert_eq!(counts.offset.load(Relaxed), 4);
            assert_eq!(counts.head.load(Relaxed), 2);
            assert_eq!(counts.get.load(Relaxed), 2);
        }
        assert_eq!(other.head.load(Relaxed), 0);
        assert_eq!(other.get.load(Relaxed), 0);
        assert_eq!(counts.conditioned.load(Relaxed), counts.get.load(Relaxed));
        other_http.abort();
        assert_eq!(worker.load().sessions, 0);
        assert_eq!(worker.load().bytes, 0);
        http.abort();
    }
}

#[tokio::test]
async fn read_through_mount_origin_is_not_interchangeable() {
    let counts = Arc::new(Counts::default());
    let (url, http) = source(0, counts.clone(), Bytes::from(vec![9; N + 251])).await;
    let a = mounted(&url);
    let other_counts = Arc::new(Counts::default());
    let (other_url, other_http) =
        source(0, other_counts.clone(), Bytes::from(vec![8; N + 251])).await;
    let b = proxy(&other_url);
    let target = "/cache/1";
    let p = plan(a.clone(), target, N as i64, TAG);
    // Same URI, ETag, generation, bucket and length, different origin.
    assert!(matches!(
        b.open_for(&a, 1, target).await,
        Err(ReadFailure::Denied)
    ));
    assert!(matches!(
        proxy(&url).open_for(&a, 2, target).await,
        Err(ReadFailure::Stale)
    ));
    assert_eq!(counts.head.load(Relaxed), 0);
    assert_eq!(other_counts.head.load(Relaxed), 0);
    let wrong = b.open(target).await.unwrap();
    assert!(matches!(
        Authorized::bind(&a, 1, p.object.clone(), wrong, ()),
        Err(Outcome::RtDenied)
    ));
    let mut r = ReadThroughReader::new(b.open(target).await.unwrap(), p, async {
        panic!("must not send Open")
    });
    assert!(r.fuse_read(0, 4).await.is_err());
    assert_eq!(r.failure(), Some(ReadFailure::Invalid));
    assert_eq!(other_counts.get.load(Relaxed), 0);
    let obj = ReadObject::resolve(&a, 1, target, N as i64, TAG).unwrap();
    let mut root = a.info().clone();
    root.ufs_path.push_str("/different");
    let wrong_root = ReadThroughSource::new(eligible(root), 1).unwrap();
    assert!(matches!(
        Authorized::open(&wrong_root, obj, ()).await,
        Err(Outcome::RtDenied)
    ));
    assert_eq!(counts.head.load(Relaxed), 0);
    let mut alias = a.info().clone();
    let region = alias.properties.remove("s3.region_name").unwrap();
    alias.properties.insert("s3.region".into(), region);
    assert!(ReadThroughSource::new(eligible(alias), 1).is_ok());
    assert!(ReadThroughSource::new(policy(ROOT), 1).is_err());
    http.abort();
    other_http.abort();
}

#[tokio::test]
async fn read_through_rejects_ambiguous_keys_before_stat() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let observed = requests.clone();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().fallback(move |method: Method, headers: HeaderMap, uri: Uri| {
        let observed = observed.clone();
        async move {
            let key = uri.path().strip_prefix("/probe-bucket/").unwrap();
            observed
                .lock()
                .unwrap()
                .push((method.clone(), key.to_owned()));
            let mut res = Response::builder()
                .header("etag", TAG)
                .header("content-length", key.len())
                .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT");
            if method == Method::HEAD {
                return res.body(Body::empty()).unwrap();
            }
            assert_eq!(headers.get("if-match").unwrap(), TAG);
            if headers.contains_key("range") {
                res = res.status(206).header(
                    "content-range",
                    format!("bytes 0-{}/{}", key.len() - 1, key.len()),
                );
            }
            res.body(Body::from(key.to_owned())).unwrap()
        }
    });
    let http = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let mount = mounted(&url);
    let src = proxy(&url);
    let mut book = Grants::new(8, TIMEOUT).unwrap();
    for bad in [
        "a ",
        " a",
        "a\t",
        "a\u{3000}",
        "a//b",
        "a/../b",
        "a/./b",
        "a%20",
        "a?x",
        "a#b",
        "a/",
        "",
    ] {
        let target = format!("/cache/{bad}");
        let mut auth = view(&mount, &target);
        let req = request(&mount, &target, 1);
        for cached in [false, true] {
            auth.cached = cached;
            let reply = auth.acquire(&mut book, Clock::now(), &req);
            assert_eq!(reply.outcome, Outcome::RtDenied as i32, "{bad:?}");
            assert!(reply.grant.is_none());
        }
        assert!(src.open(&target).await.is_err(), "{bad:?}");
    }
    // Independently exercise the adapter's last guard, without a ReadObject.
    let UfsFileSystem::Opendal(op) = UfsFileSystem::with_mount(mount.info()).unwrap() else {
        unreachable!()
    };
    for bad in ["a ", " a", "a\t", "a\u{3000}"] {
        let path = Path::new(format!("{ROOT}/{bad}")).unwrap();
        assert!(op.open_read_through(&path).await.is_err());
    }
    assert!(requests.lock().unwrap().is_empty());

    for (root, name, key) in [
        ("", "a", "a"),
        ("", "a b", "a%20b"),
        ("", "中", "%E4%B8%AD"),
        ("/prefix/", " a", "prefix/%20a"),
    ] {
        let mut info = mount.info().clone();
        info.ufs_path.push_str(root);
        let mount = eligible(info);
        let target = format!("/cache/{name}");
        let mut auth = view(&mount, &target);
        auth.length = key.len() as i64;
        let mut req = request(&mount, &target, 1);
        req.length = auth.length;
        let mut book = Grants::new(2, TIMEOUT).unwrap();
        let ticket = auth
            .acquire(&mut book, Clock::now(), &req)
            .grant
            .unwrap()
            .ticket;
        let obj = auth.claim(&mut book, Clock::now(), &ticket).unwrap();
        let src = ReadThroughSource::new(mount, 1).unwrap();
        let mut r = src.open(obj.target()).await.unwrap();
        assert!(obj.matches(src.origin().0, 1, &r));
        assert_eq!(r.read_as_string().await.unwrap(), key);
        assert_eq!(
            std::mem::take(&mut *requests.lock().unwrap()),
            [
                (Method::HEAD, key.to_owned()),
                (Method::GET, key.to_owned())
            ]
        );
    }
    http.abort();
}

fn properties(url: &str) -> std::collections::HashMap<String, String> {
    [
        ("s3.endpoint_url", url),
        ("s3.region_name", "us-east-1"),
        ("s3.force.path.style", "true"),
        ("s3.credentials.access", "fixture"),
        ("s3.credentials.secret", "fixture"),
        ("s3.credentials.disable_config_load", "true"),
        ("s3.credentials.disable_ec2_metadata", "true"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect()
}

struct Release(Book, String);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.lock().unwrap().finish(&self.1)
    }
}

fn view<'a>(mount: &'a EligibleMount, target: &'a str) -> ReadView<'a> {
    ReadView {
        serving_term: Some(1),
        generation: 1,
        mount,
        principal: Some("test"),
        target,
        version: TAG,
        length: N as i64,
        cached: false,
        worker: 1,
        session: "local",
    }
}

#[derive(Clone)]
struct Bench {
    mount: EligibleMount,
    book: Book,
    client: Arc<UfsFileSystem>,
    fallback: ReadThroughSource,
    worker: ReadThroughSource,
    budget: Arc<EndpointBudget>,
    probes: Arc<ProbeGate>,
    expected: Bytes,
    hints: UnifiedFileSystem,
}

impl Bench {
    async fn servers(
        self,
        mut master: RpcFrame,
        mut worker: RpcFrame,
        ids: std::ops::Range<usize>,
    ) {
        for idx in ids {
            let target = format!("/cache/{idx}");
            let auth = view(&self.mount, &target);
            let msg = master.receive().await.unwrap();
            let req = msg.parse_header::<Request>().unwrap();
            let reply = auth.acquire(&mut self.book.lock().unwrap(), Clock::now(), &req);
            master
                .send(MessageBuilder::success_with_header(&msg, reply).build())
                .await
                .unwrap();
            serve_one(
                &mut worker,
                &self.budget,
                TIMEOUT,
                TIMEOUT,
                |ticket| async {
                    let object =
                        auth.claim(&mut self.book.lock().unwrap(), Clock::now(), &ticket)?;
                    let lease = Release(self.book.clone(), ticket);
                    Authorized::open(&self.worker, object, lease).await
                },
            )
            .await
            .unwrap();
        }
    }

    async fn lane(
        self,
        mode: char,
        ids: std::ops::Range<usize>,
        barrier: Arc<tokio::sync::Barrier>,
        clock: Arc<std::sync::OnceLock<Clock>>,
    ) -> Vec<(u64, u64)> {
        let (ctrl, m) = pair().await;
        let mut ctrl = Some(ctrl);
        let (mut frame, w) = worker_pair().await;
        let server = (mode == 'C').then(|| tokio::spawn(self.clone().servers(m, w, ids.clone())));
        let mut hints = self.hints.clone();
        let mut drain = hints.isolated_read_hints();
        let mut samples = Vec::new();
        barrier.wait().await;
        clock.get_or_init(Clock::now);
        for idx in ids {
            let target = format!("/cache/{idx}");
            let path = Path::new(format!("{ROOT}/{idx}")).unwrap();
            let expected = &self.expected[idx % 251..idx % 251 + N];
            let start = Clock::now();
            let first = if mode == 'C' {
                let direct = self
                    .fallback
                    .open_for(&self.mount, 1, &target)
                    .await
                    .unwrap();
                let p = ReadPlan {
                    mount: self.mount.clone(),
                    object: direct.object(&target).unwrap(),
                    generation: 1,
                    peer_supported: true,
                    principal_id: Some("test".into()),
                    probes: self.probes.clone(),
                    acquire_timeout: TIMEOUT,
                };
                let object = p.object.clone();
                let control = &mut ctrl;
                let mount = p.mount.clone();
                let acquire = async move {
                    let req = Request {
                        request_id: idx as u64 + 1,
                        path: target,
                        version: TAG.into(),
                        length: N as i64,
                        miss: ReadThroughMiss {
                            term: 1,
                            generation: 1,
                            mount_id: 1,
                            fingerprint: mount.fingerprint().into(),
                            block_size: mount.block_size(),
                        },
                    };
                    let grant = request_grant(control, req, object).await?;
                    ReadChannel::new(frame, grant, 256 << 10, TIMEOUT, Instant::now() + TIMEOUT)
                };
                let mut reader = ReadThroughReader::new(direct, p, acquire);
                let first = read(&mut reader, start, expected).await;
                assert_eq!(reader.proxy_bytes(), N as i64);
                frame = reader.into_idle().unwrap().into_idle().unwrap();
                first
            } else {
                let mut direct = self.client.open_ufs(&path).await.unwrap();
                if mode == 'B' {
                    hints.async_cache(&Path::new(&target).unwrap()).unwrap();
                    assert!(drain());
                }
                read(&mut direct, start, expected).await
            };
            samples.push((first, start.elapsed().as_micros() as u64));
        }
        if let Some(task) = server {
            task.await.unwrap();
        }
        samples
    }
}

async fn read(r: &mut impl Reader, start: Clock, expected: &[u8]) -> u64 {
    let mut first = 0;
    let mut pos = 0;
    while pos < N {
        let parts = r.fuse_read(pos as i64, 128 << 10).await.unwrap();
        if pos == 0 {
            first = start.elapsed().as_micros() as u64;
        }
        let before = pos;
        for part in parts {
            let end = pos + part.len();
            assert!(part.as_slice() == &expected[pos..end]);
            pos = end;
        }
        assert!(pos > before);
    }
    r.complete().await.unwrap();
    first
}

fn tail(mut v: Vec<u64>) -> (u64, u64) {
    v.sort_unstable();
    (
        v[(95 * v.len()).div_ceil(100) - 1],
        v[(99 * v.len()).div_ceil(100) - 1],
    )
}

#[test]
#[ignore = "isolated foreground benchmark with loopback object storage"]
fn read_through_foreground() {
    let rt = Arc::new(AsyncRuntime::new("preflight", 4, 4));
    let hints = UnifiedFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
    rt.block_on(async move {
        let data=Bytes::from((0..N+251).map(|i|(i%251) as u8).collect::<Vec<_>>());
        let counts=Arc::new(Counts::default());
        let head_ms=std::env::var("PROBE_HEAD_MS").map_or(1,|v|v.parse().unwrap());
        let (url,http)=source(head_ms,counts.clone(),data.clone()).await;
        let cap=Arc::new(ReadBudget::new(32,8<<20).unwrap());
        let base=Bench{mount:mounted(&url),book:Arc::new(Mutex::new(Grants::new(10000,Duration::from_secs(30)).unwrap())),
            client:Arc::new(UfsFileSystem::with_mount(mounted(&url).info()).unwrap()),fallback:proxy(&url),worker:proxy(&url),hints,expected:data,
            budget:Arc::new(EndpointBudget::new(cap.clone(),32,8<<20).unwrap()),probes:ProbeGate::new(64)};
        for (lanes,each) in [(1,36),(8,24),(32,16)]{
            for (round,order) in ["ABC","ABC","BCA","CAB"].iter().enumerate(){
                for mode in order.chars(){
                    let files=if round==0{2}else{each};
                    let barrier=Arc::new(tokio::sync::Barrier::new(lanes+1));
                    let mut tasks=Vec::new();
                    let mut bench=base.clone();
                    bench.book=Arc::new(Mutex::new(Grants::new(10000,Duration::from_secs(30)).unwrap()));
                    let start=Arc::new(std::sync::OnceLock::new());
                    for i in 0..lanes{
                        tasks.push(tokio::spawn(bench.clone().lane(mode,i*files..(i+1)*files,barrier.clone(),start.clone())));
                    }
                    barrier.wait().await;
                    let mut all=Vec::new();
                    for task in tasks{all.extend(task.await.unwrap());}
                    let elapsed=start.get().unwrap().elapsed().as_secs_f64();
                    assert_eq!(cap.load().sessions,0);
                    assert_eq!(all.len(),lanes*files);
                    let (f95,f99)=tail(all.iter().map(|x|x.0).collect());
                    let (t95,t99)=tail(all.iter().map(|x|x.1).collect());
                    let heads=counts.head.swap(0,Relaxed);
                    let gets=counts.get.swap(0,Relaxed);
                    let count=all.len();
                    assert_eq!(gets,count);
                    assert_eq!(counts.conditioned.swap(0,Relaxed), if mode=='C' {count} else {0});
                    println!("\nmeasure,{head_ms},{lanes},{round},{mode},{count},{elapsed},{f95},{f99},{t95},{t99},{heads},{gets}");
                }
            }
        }
        http.abort();
    });
}

#[cfg(feature = "read-through-poc")]
#[tokio::test]
async fn read_through_fill_reuses_conditional_get_without_waiting_for_disk() {
    use curvine_worker::read_through::cache_writer::FillBudget;
    let data = Bytes::from((0..N + 251).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    for (frames, early, changed) in [
        (1, false, false),
        (4, false, false),
        (8, false, false),
        (4, true, false),
        (1, false, true),
    ] {
        let counts = Arc::new(Counts::default());
        let (url, http) = source(0, counts.clone(), data.clone()).await;
        let fs = proxy(&url);
        let target = if changed { "/cache/9999" } else { "/cache/1" };
        let direct = fs.open(target).await.unwrap();
        let obj = plan(mounted(&url), target, N as i64, TAG).object;
        let (c, mut s) = worker_pair().await;
        let mut ch = ReadChannel::new(
            c,
            fixture_grant(obj.clone()),
            (N / frames) as u32,
            TIMEOUT,
            Instant::now() + TIMEOUT,
        )
        .unwrap();
        let budget = EndpointBudget::new(Arc::new(ReadBudget::new(1, N).unwrap()), 1, N).unwrap();
        let fills = Arc::new(FillBudget::default());
        let (send, recv) = tokio::sync::oneshot::channel();
        let b = fills.clone();
        let server = tokio::spawn(async move {
            serve_one(&mut s, &budget, TIMEOUT, TIMEOUT, |_| async move {
                let mut auth = Authorized::open(&fs, obj.clone(), ()).await?;
                let (opened, mtime, rx) = auth.try_fill(&b).unwrap();
                assert!(opened == obj);
                assert_eq!(mtime, 1735689600000);
                assert!(auth.try_fill(&b).is_none());
                assert!(send.send(rx).is_ok());
                Ok(auth)
            })
            .await
            .unwrap()
        });
        let mut got = vec![];
        if changed {
            assert!(ch.next_frame().await.is_err());
        } else {
            for _ in 0..frames {
                got.extend_from_slice(ch.next_frame().await.unwrap().as_slice());
                if early {
                    ch.close().await.unwrap();
                    break;
                }
            }
            assert_eq!(got.len(), if early { N / frames } else { N });
            assert_eq!(got, data[1..1 + got.len()]);
        }
        // The writer has not even started draining when the entire RPC ends.
        tokio::time::timeout(TIMEOUT, server)
            .await
            .unwrap()
            .unwrap();
        let mut rx = recv.await.unwrap();
        let (ok, copy) = tokio::task::spawn_blocking(move || {
            let mut copy = vec![];
            let ok = rx
                .drain(|_, v| {
                    copy.extend_from_slice(v);
                    Ok(())
                })
                .is_ok();
            (ok, copy)
        })
        .await
        .unwrap();
        assert_eq!(ok, frames <= 4 && !early && !changed);
        if ok {
            assert_eq!(copy, got);
        }
        assert_eq!(fills.in_use(), 0);
        assert_eq!(counts.head.load(Relaxed), 2);
        assert_eq!(counts.get.load(Relaxed), counts.conditioned.load(Relaxed));
        if !early {
            assert_eq!(counts.returned.load(Relaxed), got.len());
        }
        drop(direct);
        http.abort();
    }
}
