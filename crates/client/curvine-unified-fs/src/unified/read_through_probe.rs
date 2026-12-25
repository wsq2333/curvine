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

//! Local UFS and the real FUSE reader interface. The hint stops at the batch
//! channel. The TCP relay deliberately has no cache, authorization or RPC codec.
use super::{MountValue, UnifiedFileSystem, UnifiedReader};
use curvine_config::ClusterConf;
use curvine_fs_api::{Path, Reader};
use curvine_model::MountInfo;
use curvine_runtime::runtime::{AsyncRuntime, RpcRuntime};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const FRAME: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Direct,
    Hint,
    Relay,
}

struct Fixture {
    fs: UnifiedFileSystem,
    mount: Arc<MountValue>,
    path: Path,
    source: Path,
    data: Vec<u8>,
}

impl Fixture {
    async fn open(&self) -> UnifiedReader {
        self.fs
            .open_after_cache_miss(&self.path, &self.source, &self.mount, "read_through_probe")
            .await
            .unwrap()
    }

    async fn frame(reader: &mut UnifiedReader, pos: usize, buf: &mut [u8]) {
        let parts = reader.fuse_read(pos as i64, buf.len()).await.unwrap();
        let mut n = 0;
        for part in parts {
            buf[n..n + part.len()].copy_from_slice(part.as_slice());
            n += part.len();
        }
        assert_eq!(n, buf.len(), "short read at {pos}");
    }

    async fn sample(&self, mode: Mode, offset: usize, slow: bool) -> (Duration, Duration) {
        let mut data = vec![0; self.data.len() - offset];
        // Keep connection setup outside the measured steady-state window.
        let relay = if mode == Mode::Relay {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let (client, server) = tokio::join!(
                TcpStream::connect(listener.local_addr().unwrap()),
                listener.accept()
            );
            let server = server.unwrap().0;
            server.set_nodelay(true).unwrap();
            Some((client.unwrap(), server))
        } else {
            None
        };
        let start = Instant::now();
        if mode == Mode::Hint {
            self.fs
                .async_cache_at_mount(&self.path, Some(self.mount.clone()))
                .unwrap();
        }
        let mut reader = self.open().await;
        let mut first = None;
        if let Some((mut client, mut server)) = relay {
            // Model the second UFS open and the extra hop. Bound outstanding
            // application data to one frame, including with a slow consumer.
            let producer = async {
                let mut upstream = self.open().await;
                let mut buf = vec![0; FRAME];
                for pos in (offset..self.data.len()).step_by(FRAME) {
                    let len = FRAME.min(self.data.len() - pos);
                    Self::frame(&mut upstream, pos, &mut buf[..len]).await;
                    server.write_all(&buf[..len]).await.unwrap();
                }
                server.shutdown().await.unwrap();
            };
            let consumer = async {
                for part in data.chunks_mut(FRAME) {
                    client.read_exact(part).await.unwrap();
                    if first.is_none() {
                        first = Some(start.elapsed());
                        if slow {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
                assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            };
            tokio::join!(producer, consumer);
        } else {
            for (i, part) in data.chunks_mut(FRAME).enumerate() {
                Self::frame(&mut reader, offset + i * FRAME, part).await;
                first.get_or_insert_with(|| start.elapsed());
            }
        }
        let elapsed = start.elapsed();
        assert_eq!(data, &self.data[offset..]);
        (first.unwrap(), elapsed)
    }
}

fn run(samples: usize) {
    let rt = Arc::new(AsyncRuntime::single());
    let mut fs = UnifiedFileSystem::with_rt(ClusterConf::default(), rt.clone()).unwrap();
    fs.enable_read_ufs = true;
    let (tx, mut hints) = tokio::sync::mpsc::channel(1);
    fs.batch_hints = Some(tx);
    let file = std::env::temp_dir().join(format!("curvine-probe-{}-{samples}", std::process::id()));
    let data: Vec<_> = (0..1024 * 1024 + 17).map(|i| (i % 251) as u8).collect();
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&file)
        .and_then(|mut f| std::io::Write::write_all(&mut f, &data))
        .unwrap();
    let source = Path::new(format!("file://{}", file.display())).unwrap();
    let f = Fixture {
        fs,
        data,
        path: Path::new("/mnt/probe").unwrap(),
        mount: Arc::new(
            MountValue::new(MountInfo {
                ufs_path: source.full_path().to_owned(),
                ..Default::default()
            })
            .unwrap(),
        ),
        source,
    };
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(60), async {
            f.sample(Mode::Direct, FRAME + 3, false).await;
            let (first, full) = f.sample(Mode::Relay, 0, true).await;
            assert!(full >= first + Duration::from_millis(5));
            let mut order = [Mode::Direct, Mode::Hint, Mode::Relay];
            for i in 0..=samples {
                for mode in order {
                    let (first, full) = f.sample(mode, 0, false).await;
                    assert_eq!(hints.try_recv().is_ok(), mode == Mode::Hint);
                    assert!(hints.try_recv().is_err());
                    if i > 0 {
                        println!(
                            "probe,{i},{mode:?},{},{},{}",
                            f.data.len(),
                            first.as_nanos(),
                            full.as_nanos()
                        );
                    }
                }
                order.rotate_left(1);
            }
        })
        .await
        .unwrap();
    });
    std::fs::remove_file(file).unwrap();
}

#[test]
fn read_through_probe_data_and_hint_accounting() {
    run(1);
}

#[test]
#[ignore = "local timing probe: run with --ignored --nocapture"]
fn read_through_probe_timings() {
    run(99);
}
