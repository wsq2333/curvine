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

//! Exercise both private TCP listeners. The controller and data service
//! share no handles. Only the test driver advances the isolated journal.
use super::*;
use crate::master::read_through::service::{self, Control};
use curvine_client_core::block::read_through_control::Peer;
use curvine_config::read_through::PocConfig;
use curvine_rpc::read_through_auth::Pair;
use std::net::SocketAddr;

pub(super) struct Listeners {
    pub cfg: PocConfig,
    _stop: [oneshot::Sender<()>; 2],
}

impl Listeners {
    pub async fn start(t: &Trial) -> Self {
        Self::with_control(
            t,
            Control::new(t.fs.clone(), t.mount.clone(), t.store.worker_id().unwrap()),
        )
        .await
    }
    fn config(t: &Trial) -> PocConfig {
        let key_dir = t.log.dir.join("private");
        std::fs::create_dir(&key_dir).unwrap();
        for name in ["client-master", "worker-master", "client-worker"] {
            let id = curvine_runtime::common::Utils::uuid();
            std::fs::write(key_dir.join(name), &id.as_bytes()[..32]).unwrap();
        }
        let sockets: Vec<_> = (0..2)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addr = |n: usize| -> SocketAddr { sockets[n].local_addr().unwrap() };
        PocConfig {
            tuning_file: None,
            topology: None,
            mount_id: 9,
            root: "/cache".into(),
            immutable: true,
            direct_ufs: true,
            worker_id: t.store.worker_id().unwrap(),
            master_addr: addr(0),
            worker_addr: addr(1),
            key_dir,
        }
    }
    async fn with_control(t: &Trial, control: Control) -> Self {
        let cfg = Self::config(t);
        let (ms, m) = oneshot::channel();
        let (ws, w) = oneshot::channel();
        service::run(&cfg, control, m).await.unwrap();
        curvine_worker::read_through::service::listen(
            &cfg,
            t.mount.clone(),
            t.store.clone(),
            "s".into(),
            w,
        )
        .await
        .unwrap();
        Self {
            cfg,
            _stop: [ms, ws],
        }
    }
}

pub(super) fn confirm(t: &mut Trial) {
    let start = Instant::now();
    while !t.fs.exists(TARGET).unwrap() {
        assert!(start.elapsed() < LIMIT, "writer did not publish");
        std::thread::sleep(Duration::from_millis(10));
    }
    t.log.apply(&t.fs);
    loop {
        if !t
            .fs
            .fs_dir
            .read()
            .fills
            .as_ref()
            .unwrap()
            .attempts
            .live_writer()
        {
            break;
        }
        assert!(start.elapsed() < LIMIT, "publication not confirmed");
        std::thread::sleep(Duration::from_millis(10));
    }
    let blocks = t.fs.get_block_locations(TARGET).unwrap();
    assert_eq!(blocks.block_locs.len(), 1);
    let b = &blocks.block_locs[0];
    assert_eq!(b.locs.len(), 1);
    assert_eq!(b.locs[0].worker_id, t.store.worker_id().unwrap());
    assert!(t.store.get_block(b.id).unwrap().is_final());
    assert_eq!(blocks.status.len, t.origin.data.len() as i64);
}

#[test]
fn read_through_private_endpoints() {
    isolated(
        "transport::read_through_private_endpoints",
        &[FRAME + 31],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let services = rt.block_on(Listeners::start(&t));
            proxy(&rt, &t, &services.cfg, 10);
            confirm(&mut t);
            t.origin.assert_single_copy();
            drop(services);
        },
    );
}

fn proxy(rt: &tokio::runtime::Runtime, t: &Trial, cfg: &PocConfig, id: u64) {
    let len = t.origin.data.len();
    rt.block_on(async {
        let (view, req) = read_request(&t.fs, &t.mount, id, len as i64, cfg.worker_id, "s");
        let (direct, plan) = t.client(view.generation).await;
        let object = plan.object.clone();
        let get = async {
            let master = Peer::new(cfg, Pair::ClientMaster).unwrap();
            let worker = Peer::new(cfg, Pair::ClientWorker).unwrap();
            let mut slot = Some(master.open(&[]).await?);
            let grant = acquire(&mut slot, req, object).await?;
            let conn = WorkerConnection::connect(&worker, &grant).await?;
            ReadChannel::new(
                conn,
                grant,
                FRAME as u32,
                LIMIT,
                tokio::time::Instant::now() + LIMIT,
            )
        };
        let mut reader = ReadThroughReader::new(direct, plan, get);
        verify(&mut reader, &t.origin.data).await.unwrap();
        assert_eq!(reader.proxy_bytes(), len as i64);
    });
}

#[test]
fn read_through_lost_prepare() {
    use curvine_proto::RtOp;
    isolated(
        "transport::read_through_lost_prepare",
        &[FRAME + 21],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let worker = t.store.worker_id().unwrap();
            let mut control = Control::new(t.fs.clone(), t.mount.clone(), worker);
            let counts = Arc::new(Mutex::new((Vec::new(), 0, 0)));
            let observed = counts.clone();
            control.drop_reply = Some(Box::new(move |req, reply| {
                let mut seen = observed.lock();
                match req.op() {
                    RtOp::RtPrepare if seen.0.len() < 2 => {
                        seen.0.push(reply.block.as_ref().unwrap().id);
                        true
                    }
                    RtOp::RtAbandonPrepare => {
                        assert_eq!(
                            reply.publication,
                            Some(curvine_proto::RtPublication::RtStaleResult as i32)
                        );
                        seen.1 += 1;
                        seen.1 == 1
                    }
                    RtOp::RtFinish => {
                        seen.2 += 1;
                        false
                    }
                    _ => false,
                }
            }));
            let services = rt.block_on(Listeners::with_control(&t, control));
            proxy(&rt, &t, &services.cfg, 101);
            let start = Instant::now();
            while counts.lock().2 == 0 {
                assert!(start.elapsed() < LIMIT);
                std::thread::sleep(Duration::from_millis(5));
            }
            let (blocks, abandoned, _) = counts.lock().clone();
            assert_eq!(blocks.len(), 2);
            let block = blocks[0];
            assert_eq!(blocks[1], block);
            assert!(t.store.get_raw_block_opt(block).unwrap().is_none());
            assert!(!t.fs.exists(TARGET).unwrap());
            t.origin.assert_single_copy();
            assert!(
                !t.fs
                    .fs_dir
                    .read()
                    .fills
                    .as_ref()
                    .unwrap()
                    .attempts
                    .live_writer(),
                "lost Prepare pinned the writer"
            );
            assert_eq!(abandoned, 2);
            let scheduled = || {
                t.fs.worker_manager
                    .read()
                    .get_worker(worker)
                    .unwrap()
                    .scheduled_bytes
            };
            assert_eq!(scheduled(), t.mount.block_size());
            t.log.apply(&t.fs);
            assert_eq!(t.fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
            t.log.apply(&t.fs);
            assert_eq!(t.fs.sweep_at(None, 1, i64::MAX).unwrap().waiting, 1);
            assert_eq!(scheduled(), t.mount.block_size());
            for _ in 0..2 {
                report_on(
                    &t.fs,
                    worker,
                    block,
                    false,
                    BlockReportStatus::Deleted,
                    len as i64,
                );
                assert_eq!(scheduled(), 0);
            }
            assert_eq!(t.fs.sweep_at(None, 1, i64::MAX).unwrap().removed, 1);
            proxy(&rt, &t, &services.cfg, 102);
            confirm(&mut t);
        },
    );
}

#[test]
fn read_through_registration_failed_start_is_clean() {
    isolated(
        "transport::read_through_registration_failed_start_is_clean",
        &[17],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let t = Trial::new(&rt, len);
            let cfg = Listeners::config(&t);
            // The common Trial fixture preinstalls a mount. Exercise real startup.
            t.fs.fs_dir.write().fills = None;
            rt.block_on(async {
                let busy = tokio::net::TcpListener::bind(cfg.master_addr)
                    .await
                    .unwrap();
                let (_tx, rx) = oneshot::channel();
                assert!(service::listen(&cfg, t.fs.clone(), rx).await.is_err());
                assert!(
                    t.fs.fs_dir.read().fills.is_none(),
                    "failed bind left a write guard"
                );
                drop(busy);
                let mut missing = cfg.clone();
                missing.key_dir.push("missing");
                let (_tx, rx) = oneshot::channel();
                assert!(service::listen(&missing, t.fs.clone(), rx).await.is_err());
                assert!(t.fs.fs_dir.read().fills.is_none());
                let (_tx, rx) = oneshot::channel();
                service::listen(&cfg, t.fs.clone(), rx).await.unwrap();
                assert!(t.fs.fs_dir.read().fills.is_some());
                let mut info = t.mount.info().clone();
                info.ufs_path = "s3://other/root".into();
                let wrong = cfg.resolve(&info, &t.fs.conf).unwrap();
                let (_ws, w) = oneshot::channel();
                assert!(curvine_worker::read_through::service::listen(
                    &cfg,
                    wrong,
                    t.store.clone(),
                    "s".into(),
                    w
                )
                .await
                .is_err());
                wait_unbound(cfg.worker_addr).await;
                assert_eq!(t.origin.counts.lock().heads, 0);
            });
        },
    );
}

async fn wait_unbound(addr: SocketAddr) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while tokio::net::TcpListener::bind(addr).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("listener not released on stop");
}

#[test]
fn read_through_registration_restart() {
    use curvine_client_core::block::read_through_control::binding;
    use curvine_proto::RtOp;
    isolated(
        "transport::read_through_registration_restart",
        &[FRAME + 37],
        |len| {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(3)
                .enable_all()
                .build()
                .unwrap();
            let mut t = Trial::new(&rt, len);
            let cfg = Listeners::config(&t);
            let (stop, w) = oneshot::channel();
            rt.block_on(curvine_worker::read_through::service::listen(
                &cfg,
                t.mount.clone(),
                t.store.clone(),
                "s".into(),
                w,
            ))
            .unwrap();
            // The master was offline during worker startup. Bring it up, then
            // lose registration state first in the same term and next in a new term.
            let original = t.fs.master_monitor.term();
            let worker = Peer::new(&cfg, Pair::ClientWorker).unwrap();
            for (step, term) in [original, original, original + 1].into_iter().enumerate() {
                if term != original {
                    t.fs.master_monitor.set_term_for_test(term);
                    t.fs.master_monitor.set_applied_term_for_test(term);
                    t.fs.fs_dir.write().fills = None;
                    t.fs.enable_fill_trial(t.mount.clone(), 1, Duration::from_secs(30))
                        .unwrap();
                }
                let mut ctrl = Control::new(t.fs.clone(), t.mount.clone(), cfg.worker_id);
                let (registered, mut events) = tokio::sync::mpsc::unbounded_channel();
                let mut lost = step == 0;
                ctrl.drop_reply = Some(Box::new(move |q, r| {
                    if q.op() == RtOp::RtRegister {
                        if std::mem::take(&mut lost) {
                            return true;
                        }
                        registered.send(r.scope.as_ref().unwrap().term).unwrap();
                    }
                    false
                }));
                let (ms, m) = oneshot::channel();
                rt.block_on(async {
                    service::run(&cfg, ctrl, m).await.unwrap();
                    tokio::time::timeout(Duration::from_secs(8), async {
                        assert_eq!(events.recv().await, Some(term));
                        loop {
                            if worker
                                .open(&binding(cfg.worker_id, term, "s"))
                                .await
                                .is_ok()
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .expect("worker failed to re-register");
                    if term != original {
                        assert!(worker
                            .open(&binding(cfg.worker_id, original, "s"))
                            .await
                            .is_err());
                    }
                });
                if step == 2 {
                    proxy(&rt, &t, &cfg, 900);
                    confirm(&mut t);
                    t.origin.assert_single_copy();
                    stop.send(()).unwrap();
                    rt.block_on(async {
                        wait_unbound(cfg.worker_addr).await;
                        assert!(
                            tokio::time::timeout(Duration::from_millis(5100), events.recv())
                                .await
                                .is_err()
                        );
                    });
                    break;
                }
                ms.send(()).unwrap();
                rt.block_on(wait_unbound(cfg.master_addr));
            }
        },
    );
}
