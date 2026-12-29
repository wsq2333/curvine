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

//! Loopback composition of the real foreground stream and private stage.
use super::*;
use crate::master::read_through::Grants;
use bytes::Bytes;
use curvine_client_core::block::read_through::{GrantedRead, ReadChannel, WorkerConnection};
use curvine_config::read_through::{PinnedReader, ReadObject, Route};
use curvine_fs_api::{Path, Reader};
use curvine_io::DataSlice;
use curvine_proto::READ_THROUGH_MAX_FRAME;
use curvine_rpc::handler::RpcFrame;
use curvine_worker::{
    block::{BlockMeta, BlockStore},
    read_through::{
        cache_writer::{Fill, FillBudget},
        stream::{serve_one, Authorized},
        EndpointBudget, ReadBudget,
    },
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

#[path = "v1.rs"]
mod v1;

const FRAME: usize = READ_THROUGH_MAX_FRAME as usize;
const LIMIT: Duration = Duration::from_secs(10);
const MTIME: i64 = 1_735_689_600_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Publish,
    Stall,
    Busy,
    NoPlacement,
    NoSpace,
    Cancel,
    Revoke,
    Free,
    Race,
    Replay,
    Remount,
    Replace,
    Conflict,
    LostAck,
    StartExpiry,
    WriteExpiry,
    FinalExpiry,
    LockExpiry,
    LateAck,
    NoTime,
    CompleteError,
}

impl Case {
    fn expires_before_publication(self) -> bool {
        matches!(
            self,
            Self::StartExpiry | Self::WriteExpiry | Self::FinalExpiry | Self::LockExpiry
        )
    }
}

// The HTTP fixture in curvine-worker checks HEAD and If-Match. Here each
// range read is counted at the Reader boundary, including read-ahead.
struct Source {
    mount: EligibleMount,
    generation: u64,
    path: Path,
    status: FileStatus,
    bytes: Bytes,
    pos: i64,
    chunk: DataSlice,
    ranges: Arc<Mutex<Vec<(i64, usize)>>>,
    fail_close: bool,
}

impl PinnedReader for Source {
    fn origin(&self) -> (&EligibleMount, u64) {
        (&self.mount, self.generation)
    }
    fn opened_etag(&self) -> Option<&str> {
        Some("\"v1\"")
    }
}
impl Reader for Source {
    fn status(&self) -> &FileStatus {
        &self.status
    }
    fn path(&self) -> &Path {
        &self.path
    }
    fn len(&self) -> i64 {
        self.bytes.len() as i64
    }
    fn chunk_mut(&mut self) -> &mut DataSlice {
        &mut self.chunk
    }
    fn chunk_size(&self) -> usize {
        FRAME
    }
    fn pos(&self) -> i64 {
        self.pos
    }
    fn pos_mut(&mut self) -> &mut i64 {
        &mut self.pos
    }
    async fn read_chunk0(&mut self) -> FsResult<DataSlice> {
        let start = self.pos as usize;
        let data = self.bytes.slice(start..self.bytes.len().min(start + FRAME));
        self.ranges.lock().push((self.pos, data.len()));
        Ok(DataSlice::Bytes(data))
    }
    async fn seek(&mut self, _: i64) -> FsResult<()> {
        panic!("a fill cannot reopen or seek")
    }
    async fn complete(&mut self) -> FsResult<()> {
        if self.fail_close {
            return Err(stale());
        }
        Ok(())
    }
}

// One monotonic budget from grant issuance. Only the test clock can
// advance to the exact boundary without making the foreground time out.
#[derive(Clone)]
struct Deadline {
    until: Instant,
    expired: Arc<AtomicBool>,
}

impl Deadline {
    fn expire(&self) {
        self.expired.store(true, Ordering::Release);
    }

    fn check(&self) -> FsResult<()> {
        let now = if self.expired.load(Ordering::Acquire) {
            self.until
        } else {
            Instant::now()
        };
        if now >= self.until {
            return Err(FsError::io(std::io::ErrorKind::TimedOut.into()));
        }
        Ok(())
    }
}

fn timed_out(e: &FsError) -> bool {
    matches!(e, FsError::IO(io) if io.kind() == std::io::ErrorKind::TimedOut)
}

struct Written {
    deadline: Deadline,
    attempt: Attempt,
    inode: i64,
    block: i64,
    mtime: i64,
    etag: String,
    result: FsResult<BlockMeta>,
    _writer: Fill,
}

// Runs on one blocking thread. The RPC task never waits for allocation,
// file I/O or log application. The harness joins before abort or sweep.
struct Job {
    fs: MasterFilesystem,
    mount: EligibleMount,
    request: AcquireReadThroughRequest,
    store: BlockStore,
    worker: u32,
    deadline: Deadline,
}

impl Job {
    fn write(
        self,
        opened: ReadObject,
        mtime: i64,
        mut fill: Fill,
        ready: oneshot::Sender<i64>,
    ) -> FsResult<Written> {
        let req = &self.request;
        let (v, _) = read_request(
            &self.fs,
            &self.mount,
            req.request_id,
            req.length,
            self.worker,
            "s",
        );
        self.deadline.check()?;
        let attempt = self.fs.claim_fill(&v, req)?;
        let allocate = || -> FsResult<_> {
            if attempt.object() != &opened
                || Some(attempt.principal.as_str()) != v.principal
                || attempt.worker() != self.store.worker_id()?
                || attempt.session != v.session
            {
                return Err(stale());
            }
            self.deadline.check()?;
            let inode = self.fs.begin_stage(&attempt)?;
            self.deadline.check()?;
            let located = self.fs.allocate_stage_block(&attempt)?;
            if located.locs.len() != 1
                || located.locs[0].worker_id != self.worker
                || located.has_spdk
            {
                return Err(stale());
            }
            Ok((inode, located.block))
        };
        let (inode, mut block) = match allocate() {
            Ok(pair) => pair,
            Err(e) => {
                drop(fill);
                self.fs.abort_stage(&attempt)?;
                return Err(e);
            }
        };
        block.len = opened.length();
        let _ = ready.send(block.id);
        // After allocation, return the attempt even on timeout for normal cleanup.
        let result =
            fill.write_block_if(&self.store, self.worker, &block, || self.deadline.check());
        Ok(Written {
            deadline: self.deadline,
            attempt,
            inode,
            block: block.id,
            mtime,
            etag: opened.etag().into(),
            result,
            _writer: fill,
        })
    }
}

async fn drive(
    fs: &MasterFilesystem,
    mount: &EligibleMount,
    store: &BlockStore,
    bytes: &Bytes,
    case: Case,
) -> Option<Written> {
    let worker = store.worker_id().unwrap();
    let len = bytes.len() as i64;
    let request_id = if case == Case::Publish { 4 } else { 1 };
    let (v, req) = read_request(fs, mount, request_id, len, worker, "s");
    let start = Instant::now();
    let grant_ttl = LIMIT;
    let mut book = Grants::new(2, grant_ttl).unwrap();
    let deadline = Deadline {
        until: start + LIMIT.min(grant_ttl),
        expired: Arc::default(),
    };
    let grant = v.acquire(&mut book, start, &req).grant.unwrap();
    let close = grant.ticket.clone();
    let object = ReadObject::resolve(mount, v.generation, v.target, len, v.version).unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let (c, s) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let frame = |sock: TcpStream| {
        sock.set_nodelay(true).unwrap();
        RpcFrame::with_client(sock, 64 << 10)
    };
    let mut peer = frame(s.unwrap().0);
    let client = WorkerConnection::fixture(frame(c.unwrap()), &peer, worker, v.session, grant.term);
    let mut channel = ReadChannel::new(
        client,
        GrantedRead::fixture(grant, object),
        FRAME as u32,
        LIMIT,
        (start + LIMIT).into(),
    )
    .unwrap();
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let source = Source {
        mount: mount.clone(),
        generation: v.generation,
        path: mount.source_path(v.target).unwrap(),
        status: FileStatus {
            len,
            mtime: if case == Case::NoTime { 0 } else { MTIME },
            ..Default::default()
        },
        bytes: bytes.clone(),
        pos: 0,
        chunk: DataSlice::Empty,
        ranges: ranges.clone(),
        fail_close: case == Case::CompleteError,
    };
    let fills = Arc::new(FillBudget::default());
    let reads = Arc::new(ReadBudget::new(1, FRAME).unwrap());
    let limits = EndpointBudget::new(reads.clone(), 1, FRAME).unwrap();
    let (submit, work) = oneshot::channel();
    let (ready, allocated) = oneshot::channel();
    let (finish, finished) = oneshot::channel();
    let job = Job {
        fs: fs.clone(),
        mount: mount.clone(),
        request: req.clone(),
        worker,
        store: store.clone(),
        deadline: deadline.clone(),
    };
    let server = serve_one(&mut peer, &limits, LIMIT, LIMIT, |ticket| async {
        let obj = v.claim(&mut book, Instant::now(), &ticket)?;
        let mut auth = Authorized::bind(mount, v.generation, obj, source, ticket)?;
        if let Some(opened) = auth.try_fill(&fills) {
            assert!(submit.send(opened).is_ok());
        }
        Ok(auth)
    });
    let writer = async {
        let (obj, mtime, fill) = work.await.ok()?;
        if case == Case::Stall {
            finished.await.unwrap();
        }
        if case == Case::StartExpiry {
            deadline.expire();
        }
        let result = tokio::task::spawn_blocking(move || job.write(obj, mtime, fill, ready))
            .await
            .unwrap();
        if matches!(case, Case::Busy | Case::NoPlacement) {
            assert!(result.is_err());
            None
        } else if result.as_ref().is_err_and(timed_out) {
            assert!(deadline.check().is_err());
            None
        } else {
            Some(result.unwrap())
        }
    };
    let foreground = async {
        let mut allocated = Some(allocated);
        let mut got = 0;
        while got < bytes.len() {
            let frame = channel.next_frame().await;
            if case == Case::CompleteError && got + FRAME >= bytes.len() {
                assert!(frame.is_err());
                break;
            }
            let frame = frame.unwrap();
            assert_eq!(frame.len(), FRAME.min(bytes.len() - got));
            assert_eq!(frame.as_slice(), &bytes[got..got + frame.len()]);
            got += frame.len();
            if case == Case::Cancel {
                channel.close().await.unwrap();
                break;
            }
            if matches!(case, Case::Revoke | Case::WriteExpiry) && got == FRAME {
                let block = allocated.take().unwrap().await.unwrap();
                while fills.in_use() != 0 {
                    tokio::task::yield_now().await;
                }
                assert!(!store.get_raw_block_opt(block).unwrap().unwrap().is_final());
                if case == Case::WriteExpiry {
                    deadline.expire();
                }
                let mut second = req.clone();
                second.request_id += 1;
                assert!(fs.claim_fill(&v, &second).is_err());
                if case == Case::Revoke {
                    assert!(fs.free(v.target, false).is_err());
                }
                assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
                assert!(store.get_raw_block_opt(block).unwrap().is_some());
            }
            // Explicit client pacing for the successful >4 MiB boundary.
            // Stall runs without pacing and cannot start I/O until finish.
            if case == Case::Publish && bytes.len() > 4 * FRAME {
                while fills.in_use() >= 2 * FRAME {
                    tokio::task::yield_now().await;
                }
            }
        }
        let elapsed = start.elapsed();
        let _ = finish.send(());
        elapsed
    };
    let (rpc, front, written) = tokio::join!(server, foreground, writer);
    rpc.unwrap();
    book.finish(&close);
    let total = start.elapsed();
    assert_eq!(reads.load().sessions, 0);
    assert_eq!(fills.in_use(), 0);
    assert!(fills.peak_bytes() <= 4 * FRAME);
    if case == Case::Stall {
        assert_eq!(fills.peak_bytes(), 4 * FRAME);
    }
    let ranges = ranges.lock();
    let mut pos = 0;
    for &(offset, n) in ranges.iter() {
        assert_eq!(offset, pos);
        pos += n as i64;
    }
    assert_eq!(
        pos,
        if case == Case::Cancel {
            FRAME as i64
        } else {
            len
        }
    );
    eprintln!(
        "case={case:?} bytes={pos} ranges={} peak={} foreground={front:?} drain={:?}",
        ranges.len(),
        fills.peak_bytes(),
        total - front
    );
    written
}

fn run(len: usize, case: Case) {
    let (mut log, fs, mount) = logged();
    let store = BlockStore::new("trial", &disk_conf(&log.dir)).unwrap();
    let worker = store.worker_id().unwrap();
    if case != Case::NoPlacement {
        worker_on(&fs, worker);
    }
    let next = if case.expires_before_publication() {
        run_once(
            len,
            case,
            &mut log,
            fs.clone(),
            mount.clone(),
            store.clone(),
        );
        // A new miss on the same namespace, worker and disk must be able to publish.
        Case::Publish
    } else {
        case
    };
    run_once(len, next, &mut log, fs, mount, store);
}

fn run_once(
    len: usize,
    case: Case,
    log: &mut TrialLog,
    fs: MasterFilesystem,
    mount: EligibleMount,
    store: BlockStore,
) {
    let worker = store.worker_id().unwrap();
    let owner = (case == Case::Busy).then(|| {
        let (v, req) = read_request(&fs, &mount, 3, len as i64, worker, "s");
        fs.claim_fill(&v, &req).unwrap()
    });
    let bytes = Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Dropping a timed-out join would detach the blocking writer. The RPC
    // keeps its own limits; only the harness waits for the writer to exit.
    let written = rt.block_on(drive(&fs, &mount, &store, &bytes, case));
    assert!(!fs.exists("/cache/object").unwrap());
    if written.is_none() {
        // Expiry before allocation can leave an empty stage, but never a block.
        if let Some(a) = owner {
            assert_eq!(fs.fill_phase(&a).unwrap(), Phase::Claimed);
            assert!(fs.abort_stage(&a).unwrap());
        }
        if !matches!(case, Case::Busy | Case::NoTime) {
            log.apply(&fs);
            let swept = fs.sweep_at(None, 1, i64::MAX).unwrap();
            if case == Case::NoPlacement || swept.waiting != 0 {
                assert_eq!(swept.waiting, 1);
                log.apply(&fs);
                assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
            }
        }
        if case == Case::NoPlacement {
            worker_on(&fs, worker);
            let (v, req) = read_request(&fs, &mount, 2, len as i64, worker, "s");
            let next = fs.claim_fill(&v, &req).unwrap();
            assert!(fs.abort_stage(&next).unwrap());
        }
        assert_eq!(
            fs.worker_manager
                .read()
                .get_worker(worker)
                .unwrap()
                .scheduled_bytes,
            0
        );
        assert_eq!(store.block_count().unwrap(), 0);
        assert!(
            matches!(
                case,
                Case::StartExpiry | Case::NoTime | Case::Busy | Case::NoPlacement
            ),
            "unexpected early abandonment: {case:?}"
        );
        return;
    }
    finish_write(log, fs, mount, store, bytes, case, written.unwrap());
}

fn finish_write(
    log: &mut TrialLog,
    fs: MasterFilesystem,
    mount: EligibleMount,
    store: BlockStore,
    bytes: Bytes,
    case: Case,
    written: Written,
) {
    let len = bytes.len();
    let worker = store.worker_id().unwrap();
    let scheduled = || {
        fs.worker_manager
            .read()
            .get_worker(worker)
            .unwrap()
            .scheduled_bytes
    };
    let pending = |id| {
        fs.worker_manager
            .read()
            .block_map
            .deletion_pending(worker, id)
    };
    let Written {
        deadline,
        attempt: a,
        inode,
        block,
        mtime,
        etag,
        result,
        _writer,
    } = written;
    let path = a.object.target().to_owned();
    assert!(fs.file_status_by_id("/x", Some(inode)).is_err());
    assert_eq!(scheduled(), mount.block_size());
    let publish = || fs.publish_stage_if(&a, || deadline.check());
    let mut winner = None;
    let mut freed = false;
    if result.as_ref().is_err_and(timed_out) {
        // A late finalize can leave a Final block. Only the Master may remove it.
        if case == Case::WriteExpiry {
            assert!(store.get_raw_block_opt(block).unwrap().is_none());
        }
    } else if matches!(
        case,
        Case::Stall | Case::Cancel | Case::CompleteError | Case::NoSpace
    ) {
        assert!(result.is_err());
        assert!(store.get_raw_block_opt(block).unwrap().is_none());
    } else {
        let meta = result.unwrap();
        let mut reader = store.open_reader(&meta, 0, meta.len()).unwrap();
        for chunk in bytes.chunks(FRAME) {
            assert_eq!(
                reader
                    .read_region(false, chunk.len() as i32)
                    .unwrap()
                    .as_slice(),
                chunk
            );
        }
        drop(reader);
        assert_eq!(mtime, MTIME);
        let receipt = Receipt {
            block: meta.id(),
            storage: meta.storage_type(),
            worker: store.worker_id().unwrap(),
            session: "s".into(),
            offset: 0,
            contiguous: meta.len(),
            closed: meta.is_final(),
            eof: true,
            etag,
            ufs_mtime: mtime,
        };
        if case == Case::FinalExpiry {
            deadline.expire();
        }
        let sealed = fs.seal_stage_if(&a, receipt, || deadline.check());
        if case == Case::Revoke {
            assert!(sealed.is_err());
        } else if sealed.as_ref().is_err_and(timed_out) {
            assert_eq!(fs.fill_phase(&a).unwrap(), Phase::Writing);
            assert_eq!(scheduled(), mount.block_size());
        } else {
            sealed.unwrap();
            assert_eq!(scheduled(), len as i64);
            assert!(!fs.exists(&path).unwrap());
            match case {
                Case::Free => assert!(fs.free(&path, false).is_err()),
                Case::Race => {
                    let barrier = std::sync::Barrier::new(2);
                    std::thread::scope(|scope| {
                        let publisher = scope.spawn(|| {
                            barrier.wait();
                            publish().unwrap()
                        });
                        barrier.wait();
                        freed = fs.free(&path, false).is_ok();
                        let outcome = publisher.join().unwrap();
                        if freed {
                            assert_eq!(outcome, Publication::Unknown);
                            let status = fs.file_status(&path).unwrap();
                            assert!(!status.storage_policy.cv_exists());
                            assert!(status.storage_policy.ufs_exists());
                            fs.delete(&path, false).unwrap();
                        } else {
                            assert_eq!(outcome, Publication::Stale);
                        }
                    });
                }
                Case::Replay => {
                    *fs.fs_dir.read().journal_writer.cut.lock() = Some(true);
                    assert_eq!(publish().unwrap(), Publication::Unknown);
                    assert!(fs.fill_generation().is_err());
                    assert_eq!(scheduled(), len as i64);
                    assert!(!pending(block));
                    drop(a);
                    drop(_writer);
                    drop(store);
                    let retired = fs.retire_fill_trial(worker, "s").unwrap();
                    log.apply(&fs);
                    let fresh = fresh_log();
                    let mut recovery = retired
                        .recover_fill_trial(fresh.js(), &log.js().journal_loader())
                        .unwrap();
                    worker_on(&recovery.fs, worker);
                    let mut conf = disk_conf(&log.dir);
                    conf.format_worker = false;
                    let disk = VfsDataset::from_conf("trial", &conf).unwrap();
                    assert_eq!(
                        recovery.reconcile(&disk, i64::MAX).unwrap(),
                        Publication::Published
                    );
                    assert_eq!(recovery.fs.file_status(&path).unwrap().id, inode);
                    let meta = disk.get_readable_block(block).unwrap();
                    let (_, dir) = disk.layout_for(meta).unwrap();
                    assert_eq!(
                        std::fs::read(FileLayout::block_path(&dir, meta).unwrap()).unwrap(),
                        bytes
                    );
                    return;
                }
                Case::Remount => {
                    let mut d = fs.fs_dir.write();
                    d.unprotected_unmount(9).unwrap();
                    d.unprotected_store_mount(mount.info().clone()).unwrap();
                }
                Case::Replace => {
                    fs.worker_manager
                        .write()
                        .worker_map
                        .workers
                        .get_mut(&worker)
                        .unwrap()
                        .worker_session_id = "new".into()
                }
                Case::Conflict => {
                    let mut d = fs.fs_dir.write();
                    let dst = raw(&d, &path).unwrap();
                    let inp = d
                        .create_file(dst, CreateFileOpts::with_create(false))
                        .unwrap();
                    winner = Some(d.file_status(&inp).unwrap().id);
                }
                Case::LockExpiry | Case::Publish | Case::LostAck | Case::LateAck => 'publication: {
                    let issued = if case == Case::LockExpiry {
                        let guard = fs.fs_dir.write();
                        let barrier = std::sync::Barrier::new(2);
                        std::thread::scope(|scope| {
                            let publisher = scope.spawn(|| {
                                deadline.check().unwrap();
                                barrier.wait();
                                publish()
                            });
                            barrier.wait();
                            deadline.expire();
                            drop(guard);
                            publisher.join().unwrap()
                        })
                    } else {
                        publish()
                    };
                    if issued.as_ref().is_err_and(timed_out) {
                        assert_eq!(fs.fill_phase(&a).unwrap(), Phase::Sealed);
                        break 'publication;
                    }
                    assert_ne!(case, Case::LockExpiry);
                    assert_eq!(issued.unwrap(), Publication::Unknown);
                    if case == Case::LateAck {
                        deadline.expire();
                        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
                        assert!(!pending(block));
                    }
                    assert_eq!(publish().unwrap(), Publication::Unknown);
                    let ops = fs.fs_dir.read().take_entries();
                    assert_eq!(
                        ops.iter()
                            .filter(|e| matches!(e, JournalEntry::Rename(_)))
                            .count(),
                        1
                    );
                    log.apply_ops(ops);
                    let confirmed = publish().unwrap();
                    if matches!(case, Case::LostAck | Case::LateAck) {
                        // Discard the confirmation and retry with the original capability.
                        assert_eq!(publish().unwrap(), Publication::AlreadyPublished);
                    }
                    assert_eq!(confirmed, Publication::Published);
                    assert!(fs.fs_dir.read().take_entries().is_empty());
                    let file = fs.get_block_locations(&path).unwrap();
                    assert_eq!(file.status.id, inode);
                    assert_eq!(file.status.len, len as i64);
                    assert_eq!(file.status.storage_policy.ufs_mtime, MTIME);
                    assert!(file.status.storage_policy.both_exists());
                    assert_eq!(file.block_locs.len(), 1);
                    assert_eq!(file.block_locs[0].id, block);
                    assert_eq!(file.block_locs[0].locs.len(), 1);
                    assert_eq!(file.block_locs[0].locs[0].worker_id, worker);
                    drop(a);
                    assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 0);
                    assert_eq!(scheduled(), len as i64);
                    assert!(!pending(block));
                    assert!(store.get_block(block).unwrap().is_final());
                    return;
                }
                _ => unreachable!(),
            }
            let expected = if winner.is_some() {
                Publication::Conflict
            } else {
                Publication::Stale
            };
            if !matches!(
                case,
                Case::LockExpiry | Case::Publish | Case::LostAck | Case::LateAck
            ) {
                assert_eq!(publish().unwrap(), expected);
            }
        }
    }
    if case.expires_before_publication() {
        assert!(deadline.check().is_err_and(|e| timed_out(&e)));
        assert!(!fs.exists(&path).unwrap());
        assert!(!pending(block));
        let ops = fs.fs_dir.read().take_entries();
        assert!(!ops.iter().any(|e| matches!(e, JournalEntry::Rename(_))));
        log.apply_ops(ops);
    }
    let reserved = scheduled();
    eprintln!("fill abort {case:?} block={block} reserved={reserved}");
    fs.abort_stage(&a).unwrap();
    drop(a);
    drop(_writer);
    log.apply(&fs);
    if case == Case::Replace {
        // A new session cannot certify the old disk. Keep the allocation
        // isolated for recovery, never turn an unverified report into credit.
        assert!(fs.sweep_at(None, 1, i64::MAX).is_err());
        assert!(fs.fill_generation().is_err());
        assert!(!pending(block));
        assert_eq!(scheduled(), reserved);
        assert!(store.get_block(block).unwrap().is_final());
        assert!(!fs.exists(&path).unwrap());
        return;
    }
    if !freed {
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
        assert!(!pending(block));
        log.apply(&fs);
        assert_eq!(fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
    }
    assert!(pending(block));
    assert_eq!(scheduled(), reserved);
    if store.get_raw_block_opt(block).unwrap().is_some() {
        store.remove_block(block).unwrap();
    }
    assert!(store.get_raw_block_opt(block).unwrap().is_none());
    for _ in 0..2 {
        report_on(
            &fs,
            worker,
            block,
            false,
            BlockReportStatus::Deleted,
            len as i64,
        );
        assert_eq!(scheduled(), 0);
    }
    assert_eq!(
        fs.sweep_at(None, 1, i64::MAX).unwrap().removed,
        usize::from(!freed)
    );
    assert!(!pending(block));
    eprintln!(
        "fill reclaimed block={block} after duplicate Deleted, reserved={}",
        scheduled()
    );
    assert!(fs
        .fs_dir
        .read()
        .store
        .get_inode(inode, None)
        .unwrap()
        .is_none());
    if let Some(id) = winner {
        assert_eq!(fs.file_status(&path).unwrap().id, id);
    } else {
        assert!(!fs.exists(&path).unwrap());
        assert!(
            !matches!(case, Case::Publish | Case::LostAck | Case::LateAck),
            "unexpected abandonment: {case:?}"
        );
        if !case.expires_before_publication() {
            let (v, req) = read_request(&fs, &mount, 2, len as i64, worker, "s");
            let next = fs.claim_fill(&v, &req).unwrap();
            assert!(fs.abort_stage(&next).unwrap());
        }
    }
}

#[test]
fn read_through_worker_fill_boundaries() {
    let (fs, mount) = setup();
    let b = mount.block_size();
    for (len, off) in [(0, 0), (b + 1, 0), (b, 1)] {
        assert!(mount.route(len, off, true) != Route::Proxy);
    }
    assert!(fs.fs_dir.read().fills.as_ref().unwrap().current.is_empty());
    for len in [1, FRAME - 1, FRAME, FRAME + 1, b as usize - 1, b as usize] {
        run(len, Case::Publish);
    }
}

#[test]
fn read_through_worker_fill_abandonment() {
    for case in [
        Case::NoTime,
        Case::Busy,
        Case::NoPlacement,
        Case::Cancel,
        Case::CompleteError,
        Case::Revoke,
        Case::Stall,
    ] {
        run(
            if case == Case::Stall {
                5 * FRAME
            } else {
                FRAME + 1
            },
            case,
        );
    }
}

#[test]
fn read_through_worker_fill_expiry() {
    for case in [
        Case::StartExpiry,
        Case::WriteExpiry,
        Case::FinalExpiry,
        Case::LockExpiry,
        Case::LateAck,
    ] {
        run(FRAME + 1, case);
    }
}

#[test]
fn read_through_worker_fill_publication_fences() {
    for case in [
        Case::LostAck,
        Case::Free,
        Case::Race,
        Case::Replay,
        Case::Remount,
        Case::Conflict,
        Case::Replace,
    ] {
        run(42, case);
    }
}
