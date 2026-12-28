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

//! Single-stream HTTP to disk. The control plane and store are the same
//! instances used by the stage recovery tests.
use super::*;
use curvine_client_core::block::read_through::{acquire, ReadFailure};
use curvine_rpc::{handler::Frame, message::MessageBuilder};
use curvine_unified_fs::{
    read_probe::ProbeGate,
    read_through_reader::{ReadPlan, ReadThroughReader},
    read_through_source::ReadThroughSource,
};
use source::Origin;

#[path = "v1/failures.rs"]
mod failures;
use failures::Mode;
#[path = "v1/hot_read.rs"]
mod hot_read;
#[path = "v1/source.rs"]
mod source;
const TAG: &str = "\"v1\"";
const TARGET: &str = "/cache/object";

async fn pair() -> (RpcFrame, RpcFrame) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let (c, s) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let frame = |socket: TcpStream| {
        socket.set_nodelay(true).unwrap();
        RpcFrame::with_client(socket, 64 << 10)
    };
    (frame(c.unwrap()), frame(s.unwrap().0))
}

async fn verify(reader: &mut impl Reader, expected: &[u8]) -> FsResult<()> {
    let mut buf = vec![0; 128 << 10];
    let mut pos = 0;
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        assert!(buf[..n] == expected[pos..pos + n]);
        pos += n;
    }
    assert_eq!(pos, expected.len());
    reader.complete().await
}

struct Trial {
    fs: MasterFilesystem,
    mount: EligibleMount,
    store: BlockStore,
    origin: Origin,
    fills: Arc<FillBudget>,
    book: Mutex<Grants>,
    log: TrialLog,
}

impl Trial {
    fn new(rt: &tokio::runtime::Runtime, len: usize) -> Self {
        let bytes = Bytes::from((0..len).map(|n| (n % 251) as u8).collect::<Vec<_>>());
        let origin = rt.block_on(Origin::start(bytes));
        let (log, fs, mount) = origin.setup();
        let store = BlockStore::new("trial", &disk_conf(&log.dir)).unwrap();
        worker_on(&fs, store.worker_id().unwrap());
        Self {
            fs,
            mount,
            store,
            origin,
            fills: Arc::default(),
            book: Mutex::new(Grants::new(8, LIMIT).unwrap()),
            log,
        }
    }

    async fn client(
        &self,
        generation: u64,
    ) -> (
        curvine_unified_fs::read_through_source::BoundReader,
        ReadPlan,
    ) {
        let client_source = ReadThroughSource::new(self.mount.clone(), generation).unwrap();
        let direct = client_source
            .open_for(&self.mount, generation, TARGET)
            .await
            .unwrap();
        let object = direct.object(TARGET).unwrap();
        let plan = ReadPlan {
            mount: self.mount.clone(),
            object,
            generation,
            peer_supported: true,
            principal_id: Some("test".into()),
            probes: ProbeGate::new(2),
            acquire_timeout: LIMIT,
        };
        (direct, plan)
    }

    async fn cold(&self, id: u64, mode: Mode) -> Written {
        let worker = self.store.worker_id().unwrap();
        let len = self.origin.data.len() as i64;
        let (v, req) = read_request(&self.fs, &self.mount, id, len, worker, "s");
        let (direct, plan) = self.client(v.generation).await;
        let object = plan.object.clone();
        assert_eq!(object.length(), req.length);
        assert_eq!(object.etag(), req.version);
        let worker_source = ReadThroughSource::new(self.mount.clone(), v.generation).unwrap();
        let (control, mut master) = pair().await;
        let mut control = Some(control);
        let (client, mut peer) = pair().await;
        let client = WorkerConnection::fixture(client, &peer, worker, v.session, req.miss.term);
        let reads = Arc::new(ReadBudget::new(1, FRAME).unwrap());
        let budget = EndpointBudget::new(reads.clone(), 1, FRAME).unwrap();
        let (submit, work) = oneshot::channel();
        let (done, finished) = oneshot::channel();
        let start = Instant::now();
        let job = Job {
            fs: self.fs.clone(),
            mount: self.mount.clone(),
            request: req.clone(),
            store: self.store.clone(),
            worker,
            deadline: Deadline {
                until: start + LIMIT,
                expired: Arc::default(),
            },
        };
        let deadline = job.deadline.clone();
        let (ready, allocated) = oneshot::channel();
        let (sent, drained) = oneshot::channel();
        let server = async {
            let msg = master.receive().await.unwrap();
            let request = msg.parse_header::<AcquireReadThroughRequest>().unwrap();
            assert_eq!(request, req);
            let reply = v.acquire(&mut self.book.lock(), start, &request);
            let ticket = reply.grant.as_ref().unwrap().ticket.clone();
            master
                .send(MessageBuilder::success_with_header(&msg, reply).build())
                .await
                .unwrap();
            let served = serve_one(&mut peer, &budget, LIMIT, LIMIT, |ticket| async {
                let obj = v.claim(&mut self.book.lock(), Instant::now(), &ticket)?;
                let mut auth = Authorized::open(&worker_source, obj, ticket).await?;
                assert!(submit.send(auth.try_fill(&self.fills).unwrap()).is_ok());
                Ok(auth)
            })
            .await;
            if mode == Mode::Disconnect {
                // TCP EOF can decode as an empty frame. Rejecting that
                // frame may succeed before the peer's reset is observed.
                eprintln!("V1 disconnected, server={served:?}");
            } else {
                served.unwrap();
            }
            let _ = sent.send(());
            ticket
        };
        let foreground = async {
            let mut reader = ReadThroughReader::new(direct, plan, async {
                let grant = acquire(&mut control, req.clone(), object).await?;
                ReadChannel::new(client, grant, FRAME as u32, LIMIT, (start + LIMIT).into())
            });
            match mode {
                Mode::Close | Mode::Disconnect | Mode::Change | Mode::Expire => {
                    let mut head = vec![0; FRAME];
                    assert_eq!(reader.read_full(&mut head).await.unwrap(), FRAME);
                    assert!(head == self.origin.data[..FRAME]);
                    assert_eq!(reader.proxy_bytes(), FRAME as i64);
                    match mode {
                        Mode::Close => reader.complete().await.unwrap(),
                        Mode::Disconnect => drop(reader),
                        Mode::Change => {
                            // OpenDAL prefetches several ranges. Already pinned bytes
                            // may still be delivered, but the first 412 must be terminal.
                            self.origin.counts.lock().replaced = true;
                            let mut pos = FRAME;
                            while let Ok(n) = reader.read(&mut head).await {
                                assert!(n > 0 && pos + n < self.origin.data.len());
                                assert!(head[..n] == self.origin.data[pos..pos + n]);
                                pos += n;
                            }
                            assert_eq!(reader.failure(), Some(ReadFailure::SourceChanged));
                            assert_eq!(reader.proxy_bytes(), pos as i64);
                            assert!(reader.read(&mut [0]).await.is_err());
                        }
                        Mode::Expire => {
                            let block = allocated.await.unwrap();
                            tokio::time::timeout(LIMIT, async {
                                while self.fills.in_use() != 0 {
                                    tokio::task::yield_now().await;
                                }
                            })
                            .await
                            .unwrap();
                            deadline.expire();
                            let mut next = req.clone();
                            next.request_id += 1;
                            assert!(self.fs.claim_fill(&v, &next).is_err());
                            assert_eq!(self.fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
                            assert!(!self
                                .store
                                .get_raw_block_opt(block)
                                .unwrap()
                                .unwrap()
                                .is_final());
                            verify(&mut reader, &self.origin.data[FRAME..])
                                .await
                                .unwrap();
                            assert_eq!(reader.proxy_bytes(), len);
                        }
                        _ => unreachable!(),
                    }
                }
                _ => {
                    verify(&mut reader, &self.origin.data).await.unwrap();
                    assert_eq!(reader.proxy_bytes(), len);
                }
            }
            let _ = done.send(());
            eprintln!("V1 foreground={:?}", start.elapsed());
        };
        let writer = async {
            let (opened, mtime, fill) = work.await.unwrap();
            if matches!(mode, Mode::Stall | Mode::Busy) {
                finished.await.unwrap();
                drained.await.unwrap();
                if mode == Mode::Busy {
                    self.second_read(id + 1).await;
                }
            }
            tokio::task::spawn_blocking(move || job.write(opened, mtime, fill, ready))
                .await
                .unwrap()
                .unwrap()
        };
        let (ticket, (), written) = tokio::join!(server, foreground, writer);
        self.book.lock().finish(&ticket);
        assert_eq!(reads.load().sessions, 0);
        assert_eq!(self.fills.in_use(), 0);
        assert!(self.fills.peak_bytes() <= 4 * FRAME);
        assert!(!self.fs.exists(TARGET).unwrap());
        written
    }

    fn finish(&mut self, written: Written, case: Case) {
        finish_write(
            &mut self.log,
            self.fs.clone(),
            self.mount.clone(),
            self.store.clone(),
            self.origin.data.clone(),
            case,
            written,
        );
    }
}

// Isolate per-process metrics, Worker globals and journal runtimes from
// other tests (including recovery fixtures that deliberately retain state).
fn isolated(test: &str, sizes: &[usize], run: impl FnOnce(usize)) {
    const KEY: &str = "CURVINE_V1_TEST_CASE";
    if let Ok(s) = std::env::var(KEY) {
        let n = s.parse().unwrap();
        assert!(sizes.contains(&n));
        run(n);
        return;
    }
    let name = format!("{}::{test}", module_path!().split_once("::").unwrap().1);
    for case in sizes {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture", "--test-threads=1"])
            .env(KEY, case.to_string())
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&output.stdout);
        eprintln!(
            "V1 child case={case}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.status.success() && out.contains("test result: ok. 1 passed"),
            "{name} case={case}: {out}"
        );
    }
}

#[test]
fn read_through_http_fill() {
    let block = 16 << 20;
    isolated(
        "read_through_http_fill",
        &[1, FRAME, block - 1, block, 5 * FRAME],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();

            let mut t = Trial::new(&rt, len);
            assert_eq!(t.mount.block_size(), block as i64);
            let stall = len == 5 * FRAME;
            let start = Instant::now();
            let written = rt.block_on(t.cold(1, if stall { Mode::Stall } else { Mode::Normal }));
            t.origin.assert_single_copy();
            eprintln!(
                "V1 cold bytes={len} stall={stall} peak={} result={:?}",
                t.fills.peak_bytes(),
                written.result.as_ref().err()
            );
            t.finish(written, if stall { Case::Stall } else { Case::Publish });
            assert_eq!(t.fs.exists(TARGET).unwrap(), !stall);
            eprintln!("V1 settled={:?}", start.elapsed());
        },
    );
}

#[path = "v1/transport.rs"]
mod transport;
