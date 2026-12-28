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
    async fn with_control(t: &Trial, control: Control) -> Self {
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
        let cfg = PocConfig {
            mount_id: 9,
            root: "/cache".into(),
            immutable: true,
            direct_ufs: true,
            worker_id: t.store.worker_id().unwrap(),
            master_addr: addr(0),
            worker_addr: addr(1),
            key_dir,
        };
        drop(sockets);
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
