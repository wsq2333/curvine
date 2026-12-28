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

//! Ordinary SDK over loopback RPC. Both endpoints see the original stage
//! namespace and store. No per-client mount or location cache is preloaded.
use super::transport::{confirm, Listeners};
use super::*;
use curvine_config::read_through::PocConfig;
use curvine_config::ClusterConf;
use curvine_fs_api::{FileSystem, RpcCode};
use curvine_model::ProtoUtils;
use curvine_net::net::InetAddr;
use curvine_proto::{
    BlockReadRequest, DataHeaderProto, GetBlockLocationsRequest, GetBlockLocationsResponse,
    GetMountTableResponse,
};
use curvine_rpc::message::{Message, RequestStatus};
use curvine_runtime::runtime::RpcRuntime;
use curvine_unified_fs::{UnifiedFileSystem, UnifiedReader};
use curvine_worker::{handler::ReadHandler, worker_server::Worker};

#[derive(Default, Debug)]
struct Trace {
    mounts: usize,
    refused: usize,
    lookups: Vec<(i64, i64, u32)>,
    reads: Vec<(i64, usize, usize)>,
    unexpected: Vec<i8>,
}

impl Trace {
    fn hit(&self, expected: (i64, i64, u32), len: usize) -> bool {
        if self.mounts == 0
            || self.refused != 0
            || self.lookups.is_empty()
            || !self.unexpected.is_empty()
            || self.lookups.iter().any(|&v| v != expected)
        {
            return false;
        }
        let mut reads = self.reads.clone();
        reads.sort_by_key(|r| r.1);
        let mut pos = 0;
        for (block, start, end) in reads {
            if block != expected.1 || start != pos || end <= start {
                return false;
            }
            pos = end;
        }
        pos == len
    }
}

#[derive(Clone)]
struct Endpoint {
    fs: MasterFilesystem,
    store: Option<BlockStore>,
    trace: Arc<Mutex<Trace>>,
    refuse: Arc<AtomicBool>,
}

impl Endpoint {
    fn metadata(&self, msg: &Message) -> FsResult<Message> {
        let reply = match RpcCode::from(msg.code()) {
            RpcCode::GetFilesystemInfo => MessageBuilder::success_with_header(
                msg,
                ProtoUtils::filesystem_info_to_pb(self.fs.filesystem_info()?),
            )
            .build(),
            RpcCode::ClientHeartbeat => msg.success(),
            RpcCode::GetMountTable => {
                let mounts = self.fs.fs_dir.read().get_mount_table()?;
                self.trace.lock().mounts += 1;
                MessageBuilder::success_with_header(
                    msg,
                    GetMountTableResponse {
                        mount_table: mounts
                            .into_iter()
                            .map(ProtoUtils::mount_info_to_pb)
                            .collect(),
                    },
                )
                .build()
            }
            RpcCode::GetBlockLocations => {
                let q: GetBlockLocationsRequest = msg.parse_header()?;
                let blocks = self.fs.get_block_locations(&q.path)?;
                let b = &blocks.block_locs[0];
                self.trace
                    .lock()
                    .lookups
                    .push((blocks.status.id, b.id, b.locs[0].worker_id));
                MessageBuilder::success_with_header(
                    msg,
                    GetBlockLocationsResponse {
                        blocks: ProtoUtils::file_blocks_to_pb(blocks),
                    },
                )
                .build()
            }
            _ => {
                self.trace.lock().unexpected.push(msg.code());
                return Err(stale());
            }
        };
        Ok(reply)
    }

    async fn connection(self, sock: TcpStream) {
        let mut frame = RpcFrame::with_client(sock, 64 << 10);
        let mut handler = self
            .store
            .clone()
            .map(|store| ReadHandler::new(store).unwrap());
        let (mut block, mut offset) = (0, 0usize);
        while let Ok(msg) = frame.receive().await {
            // RpcFrame represents transport EOF with a local, untimed sentinel.
            if msg.is_empty() && msg.time.is_none() {
                break;
            }
            let result = if let Some(h) = &mut handler {
                if RpcCode::from(msg.code()) != RpcCode::ReadBlock {
                    self.trace.lock().unexpected.push(msg.code());
                    break;
                }
                if self.refuse.load(Ordering::Acquire) {
                    self.trace.lock().refused += 1;
                    let _ = frame
                        .send(msg.error_ext(&FsError::file_not_found(TARGET)))
                        .await;
                    break;
                }
                if msg.request_status() == RequestStatus::Open {
                    let q: BlockReadRequest = msg.parse_header().unwrap();
                    assert!(!q.short_circuit);
                    block = q.id;
                    offset = q.off as usize;
                }
                h.handle(&msg)
            } else {
                self.metadata(&msg)
            };
            let reply = result.unwrap_or_else(|e| msg.error_ext(&e));
            if handler.is_some()
                && msg.request_status() == RequestStatus::Running
                && reply.data_len() > 0
            {
                if msg.header_len() > 0 {
                    let h: DataHeaderProto = msg.parse_header().unwrap();
                    offset = h.offset as usize;
                }
                self.trace
                    .lock()
                    .reads
                    .push((block, offset, offset + reply.data_len()));
                offset += reply.data_len();
            }
            if frame.send(reply).await.is_err() {
                break;
            }
        }
    }

    async fn serve(self, listener: TcpListener) {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            connections.spawn(self.clone().connection(socket));
        }
    }
}

pub(super) struct Hot {
    master: InetAddr,
    trace: Arc<Mutex<Trace>>,
    refuse: Arc<AtomicBool>,
    servers: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Hot {
    fn drop(&mut self) {
        for server in &self.servers {
            server.abort();
        }
    }
}

impl Hot {
    pub(super) async fn start(t: &Trial) -> Self {
        Worker::init_read_through_test(disk_conf(&t.log.dir), t.store.clone()).unwrap();
        let refuse = Arc::new(AtomicBool::new(false));
        let master = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = InetAddr::new("127.0.0.1", master.local_addr().unwrap().port());
        let worker = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let worker_id = t.store.worker_id().unwrap();
        t.fs.worker_manager
            .write()
            .worker_map
            .workers
            .get_mut(&worker_id)
            .unwrap()
            .address = WorkerAddress {
            worker_id,
            hostname: "127.0.0.1".into(),
            ip_addr: "127.0.0.1".into(),
            rpc_port: worker.local_addr().unwrap().port().into(),
            web_port: 0,
        };
        let trace = Arc::new(Mutex::new(Trace::default()));
        let m = Endpoint {
            fs: t.fs.clone(),
            store: None,
            trace: trace.clone(),
            refuse: refuse.clone(),
        };
        let w = Endpoint {
            store: Some(t.store.clone()),
            ..m.clone()
        };
        Self {
            master: addr,
            trace,
            refuse,
            servers: vec![tokio::spawn(m.serve(master)), tokio::spawn(w.serve(worker))],
        }
    }

    pub(super) async fn stop(mut self) {
        for server in self.servers.drain(..) {
            server.abort();
            assert!(server.await.unwrap_err().is_cancelled());
        }
    }

    // Each invocation creates a new ordinary SDK context and pool.
    fn ordinary(&self, t: &Trial) -> (Trace, usize, bool, FsResult<()>) {
        self.configured(t, None, false, |_, _| {}, None)
    }

    fn config(&self, cfg: Option<PocConfig>, batch: bool) -> ClusterConf {
        let mut conf = ClusterConf::default();
        conf.client.master_addrs = vec![self.master.clone()];
        conf.client.hostname = "127.0.0.1".into();
        conf.client.enable_unified_fs = true;
        conf.client.enable_rust_read_ufs = true;
        conf.client.read_parallel = 1;
        conf.client.short_circuit = false;
        conf.client.conn_retry_max_duration_ms = 300;
        conf.client.rpc_retry_max_duration_ms = 500;
        conf.client.rpc_timeout_ms = 500;
        conf.read_through_poc = cfg;
        conf.transfer.enable_batch_load = batch;
        if batch {
            conf.transfer.endpoints = vec![self.master.to_string()];
        }
        conf
    }

    fn configured(
        &self,
        t: &Trial,
        cfg: Option<PocConfig>,
        batch: bool,
        after_open: impl FnOnce(&UnifiedFileSystem, &UnifiedReader),
        proxy: Option<usize>,
    ) -> (Trace, usize, bool, FsResult<()>) {
        *self.trace.lock() = Trace::default();
        let before = t.origin.counts.lock().clone();
        let conf = self.config(cfg, batch);
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        let mut client = UnifiedFileSystem::with_rt(conf, rt.clone()).unwrap();
        let mut hint = client.isolated_read_hints();
        let result = rt.block_on(async {
            let mut reader = Box::pin(client.open(&Path::new(TARGET)?)).await?;
            after_open(&client, &reader);
            Box::pin(verify(&mut reader, &t.origin.data)).await?;
            if let Some(n) = proxy {
                let bytes = match &reader {
                    UnifiedReader::ReadThrough(r) => r.proxy_bytes(),
                    _ => 0,
                };
                assert_eq!(bytes, n as i64);
            }
            Ok(())
        });
        let got_hint = hint();
        drop(client);
        drop(rt);
        let after = t.origin.counts.lock();
        let gets = after.gets - before.gets;
        let heads = after.heads - before.heads;
        let body: usize = after.ranges[before.ranges.len()..]
            .iter()
            .map(|r| r.len())
            .sum();
        if gets == 0 {
            assert_eq!(body, 0);
        }
        drop(after);
        let trace = std::mem::take(&mut *self.trace.lock());
        eprintln!(
            "V1 sdk mounts={} locations={:?} reads={} unexpected={:?} HEAD={heads} GET={gets} bytes={body} hint={got_hint} result={result:?}",
            trace.mounts, trace.lookups, trace.reads.len(), trace.unexpected
        );
        (trace, gets, got_hint, result)
    }

    pub(super) fn assert_hit(&self, t: &Trial) {
        let file = t.fs.get_block_locations(TARGET).unwrap();
        let expected = (
            file.status.id,
            file.block_locs[0].id,
            t.store.worker_id().unwrap(),
        );
        let (trace, gets, hint, result) = self.ordinary(t);
        result.unwrap();
        assert!(trace.hit(expected, t.origin.data.len()), "{trace:?}");
        assert_eq!(gets, 0);
        assert!(!hint);
    }
}

#[test]
fn read_through_fresh_sdk() {
    let b = 16 << 20;
    isolated(
        "hot_read::read_through_fresh_sdk",
        &[1, FRAME, b - 1, b],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let hot = rt.block_on(Hot::start(&t));

            // Both unset and explicitly disabled use ordinary auto-cache.
            let off = curvine_config::read_through::ReadPolicy::default();
            for policy in [
                off,
                curvine_config::read_through::ReadPolicy {
                    enabled: false,
                    immutable: true,
                    direct_ufs: true,
                },
            ] {
                assert!(policy
                    .validate(t.mount.info(), &Default::default())
                    .unwrap()
                    .is_none());
                let (trace, gets, hint, result) = hot.ordinary(&t);
                result.unwrap();
                assert!(hint && gets > 0 && trace.reads.is_empty() && trace.unexpected.is_empty());
                *t.origin.counts.lock() = Default::default();
                assert_eq!(t.fills.peak_bytes(), 0);
            }

            let written = rt.block_on(t.cold(1, Mode::Normal));
            t.finish(
                written,
                if len == FRAME {
                    Case::LateAck
                } else {
                    Case::Publish
                },
            );
            t.origin.assert_single_copy();
            hot.assert_hit(&t);
            t.origin.deny.store(true, Ordering::Release);
            hot.assert_hit(&t);
            if len == FRAME {
                // If the SDK falls back after a failed block open, correct
                // bytes alone must not satisfy the hit predicate.
                t.origin.deny.store(false, Ordering::Release);
                hot.refuse.store(true, Ordering::Release);
                let (trace, gets, _, result) = hot.ordinary(&t);
                assert!(!trace.lookups.is_empty());
                assert!(!trace.hit(trace.lookups[0], len));
                assert!(trace.refused > 0 && trace.reads.is_empty() && gets > 0);
                result.unwrap();
            }
            rt.block_on(hot.stop());
        },
    );
}

#[test]
fn read_through_poc_open() {
    let b = 16 << 20;
    isolated(
        "hot_read::read_through_poc_open",
        &[0, 1, FRAME, b - 1, b, b + 1],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let hot = rt.block_on(Hot::start(&t));
            let svc = rt.block_on(Listeners::start(&t));
            let eligible = (1..=b).contains(&len);
            let (trace, _, hint, result) = hot.configured(
                &t,
                Some(svc.cfg.clone()),
                len % 2 == 0,
                |_, _| {},
                Some(if eligible { len } else { 0 }),
            );
            result.unwrap();
            assert!(!hint && trace.reads.is_empty() && trace.unexpected.is_empty());
            if eligible {
                confirm(&mut t);
                t.origin.assert_single_copy();
                hot.assert_hit(&t);
                let (trace, gets, hint, result) = hot.configured(
                    &t,
                    Some(svc.cfg.clone()),
                    true,
                    |_, r| assert!(matches!(r, UnifiedReader::Fallback(_))),
                    Some(0),
                );
                result.unwrap();
                assert!(!hint && gets == 0 && !trace.reads.is_empty());
            } else {
                let counts = t.origin.counts.lock().clone();
                assert_eq!(counts.heads, 1);
                assert_eq!(counts.gets, counts.conditional);
                assert!(!t.fs.exists(TARGET).unwrap());
            }
            rt.block_on(hot.stop());
        },
    );
}

#[test]
fn read_through_poc_bypass() {
    isolated("hot_read::read_through_poc_bypass", &[FRAME + 17], |len| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(3)
            .enable_all()
            .build()
            .unwrap();
        let t = Trial::new(&rt, len);
        let hot = rt.block_on(Hot::start(&t));
        let svc = rt.block_on(Listeners::start(&t));
        let mut other = svc.cfg.clone();
        other.root = "/other".into();
        other.mount_id += 1;
        let mut mismatch = svc.cfg.clone();
        mismatch.mount_id += 1;
        let mut offline = svc.cfg.clone();
        let spare = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        offline.master_addr = spare.local_addr().unwrap();
        drop(spare);
        for batch in [false, true] {
            for opt in [None, Some(other.clone())] {
                let (_, gets, hint, result) = hot.configured(&t, opt, batch, |_, _| {}, Some(0));
                result.unwrap();
                assert!(gets > 0 && hint);
            }
            let (_, gets, hint, result) =
                hot.configured(&t, Some(mismatch.clone()), batch, |_, _| {}, None);
            assert!(result.is_err() && !hint && gets == 0);
            *t.origin.counts.lock() = Default::default();
            let (_, gets, hint, result) =
                hot.configured(&t, Some(offline.clone()), batch, |_, _| {}, Some(0));
            result.unwrap();
            assert!(!hint && gets > 0);
            assert_eq!(t.origin.counts.lock().conditional, gets);
        }
        *t.origin.counts.lock() = Default::default();
        let (_, gets, hint, result) = hot.configured(
            &t,
            Some(svc.cfg.clone()),
            true,
            |_, r| {
                assert!(matches!(r, UnifiedReader::ReadThrough(_)));
                t.origin.counts.lock().replaced = true;
            },
            None,
        );
        assert!(result.is_err() && !hint && gets == 0);
        assert!(!t.fs.exists(TARGET).unwrap());
        rt.block_on(hot.stop());
    });
}

#[test]
fn read_through_poc_racing_opens() {
    isolated(
        "hot_read::read_through_poc_racing_opens",
        &[FRAME + 53],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let hot = rt.block_on(Hot::start(&t));
            let svc = rt.block_on(Listeners::start(&t));
            let conf = hot.config(Some(svc.cfg.clone()), true);
            let pool = Arc::new(conf.client_rpc_conf().create_runtime());
            let first = UnifiedFileSystem::with_rt(conf, pool.clone()).unwrap();
            let second =
                UnifiedFileSystem::with_rt(hot.config(Some(svc.cfg.clone()), false), pool.clone())
                    .unwrap();
            // Keep real legacy routing installed. All opens see the miss before
            // releasing the first reads. Two share a probe gate, one does not.
            rt.block_on(async {
                let path = Path::new(TARGET).unwrap();
                let mut readers = Vec::new();
                for client in [&first, &first, &second] {
                    let reader = Box::pin(client.open(&path)).await.unwrap();
                    assert!(matches!(&reader, UnifiedReader::ReadThrough(_)));
                    readers.push(reader);
                }
                assert_eq!(t.origin.counts.lock().gets, 0);
                let [a, b, c] = &mut readers[..] else {
                    unreachable!()
                };
                let gate = tokio::sync::Barrier::new(3);
                let data = &t.origin.data;
                async fn read(
                    gate: &tokio::sync::Barrier,
                    reader: &mut UnifiedReader,
                    data: &[u8],
                ) -> i64 {
                    gate.wait().await;
                    Box::pin(verify(reader, data)).await.unwrap();
                    let UnifiedReader::ReadThrough(r) = reader else {
                        unreachable!()
                    };
                    r.proxy_bytes()
                }
                let (x, y, z) = tokio::join!(
                    read(&gate, a, data),
                    read(&gate, b, data),
                    read(&gate, c, data)
                );
                assert_eq!(x + y + z, len as i64);
            });
            confirm(&mut t);
            let counts = t.origin.counts.lock().clone();
            assert_eq!(counts.heads, 4);
            assert_eq!(counts.gets, counts.conditional);
            assert_eq!(
                counts.ranges.iter().map(|r| r.len()).sum::<usize>(),
                3 * len
            );
            assert!(hot.trace.lock().unexpected.is_empty());
            hot.assert_hit(&t);
            rt.block_on(hot.stop());
        },
    );
}
