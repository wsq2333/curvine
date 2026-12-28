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

//! One shared grant book per trial. Keep the original release point after
//! the writer join, including when another reader arrives during drain.
use super::*;
use curvine_model::{ExtendedBlock, FileType};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Normal,
    Stall,
    Busy,
    Close,
    Disconnect,
    Change,
    Expire,
}

impl Trial {
    pub(super) async fn second_read(&self, id: u64) {
        let len = self.origin.data.len();
        assert_eq!(self.fills.in_use(), len);
        self.origin.assert_single_copy();
        let (v, req) = read_request(
            &self.fs,
            &self.mount,
            id,
            len as i64,
            self.store.worker_id().unwrap(),
            "s",
        );
        let (direct, plan) = self.client(v.generation).await;
        let object = plan.object.clone();
        let (client, mut master) = pair().await;
        let server = async {
            let msg = master.receive().await.unwrap();
            let request = msg.parse_header::<AcquireReadThroughRequest>().unwrap();
            assert_eq!(request, req);
            let reply = v.acquire(&mut self.book.lock(), Instant::now(), &request);
            assert_eq!(reply.outcome(), curvine_proto::ReadThroughOutcome::RtBusy);
            assert!(reply.grant.is_none());
            master
                .send(MessageBuilder::success_with_header(&msg, reply).build())
                .await
                .unwrap();
        };
        let front = async {
            let mut slot = Some(client);
            let mut reader = ReadThroughReader::new(direct, plan, async {
                match acquire(&mut slot, req.clone(), object).await {
                    Err(ReadFailure::Busy) => Err(ReadFailure::Busy),
                    _ => panic!("second read must observe an occupied path"),
                }
            });
            verify(&mut reader, &self.origin.data).await.unwrap();
            assert_eq!(reader.proxy_bytes(), 0);
        };
        tokio::join!(server, front);
        let stats = self.origin.counts.lock();
        assert_eq!(stats.heads, 3);
        assert_eq!(stats.conditional, 2);
        assert_eq!(stats.gets, 2);
        assert_eq!(stats.ranges, [0..len, 0..len]);
        assert_eq!(self.fills.in_use(), len);
        eprintln!("V1 Busy extra_bytes={len} {stats:?}");
    }

    async fn bypass(&self) {
        let b = self.mount.block_size();
        let generation = self.fs.fill_generation().unwrap();
        for (len, route) in [(0, Route::Direct), (b + 1, Route::MultiBlock)] {
            assert_eq!(self.mount.route(len, 0, true), route);
            assert!(ReadObject::resolve(&self.mount, generation, TARGET, len, TAG).is_none());
        }
        let (direct, plan) = self.client(generation).await;
        assert_eq!(self.mount.route(direct.len(), 1, true), Route::Direct);
        let mut reader =
            ReadThroughReader::new(direct, plan, async { panic!("seek must bypass acquire") });
        reader.seek(1).await.unwrap();
        verify(&mut reader, &self.origin.data[1..]).await.unwrap();
        assert_eq!(reader.proxy_bytes(), 0);
        assert_eq!(self.fills.peak_bytes(), 0);
        assert!(!self.fs.exists(TARGET).unwrap());
    }
}

#[test]
fn read_through_contention() {
    isolated("failures::read_through_contention", &[FRAME], |len| {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let mut t = Trial::new(&rt, len);
        let hot = rt.block_on(hot_read::Hot::start(&t));
        let written = rt.block_on(t.cold(1, Mode::Busy));
        // The first stream and writer have exited. Probe authorization
        // while the namespace is still cold, before the only rename.
        let (v, req) = read_request(
            &t.fs,
            &t.mount,
            3,
            len as i64,
            t.store.worker_id().unwrap(),
            "s",
        );
        let grant = v
            .acquire(&mut t.book.lock(), Instant::now(), &req)
            .grant
            .unwrap();
        t.book.lock().finish(&grant.ticket);
        t.finish(written, Case::Publish);
        hot.assert_hit(&t);
        rt.block_on(hot.stop());
    });
}

#[test]
fn read_through_recovery() {
    let cases = [
        (Mode::Close, Case::Cancel),
        (Mode::Disconnect, Case::Cancel),
        (Mode::Change, Case::CompleteError),
        (Mode::Expire, Case::WriteExpiry),
        (Mode::Normal, Case::NoSpace),
        (Mode::Normal, Case::Free),
        (Mode::Normal, Case::Remount),
    ];
    let ids: Vec<_> = (0..cases.len()).collect();
    isolated("failures::read_through_recovery", &ids, |i| {
        let (mode, case) = cases[i];
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        // Cross the default four-range prefetch window so the
        // replacement cannot be hidden by a fully buffered object.
        let len = if mode == Mode::Change {
            8 * FRAME + 1
        } else {
            FRAME + 1
        };
        let mut t = Trial::new(&rt, len);
        if case == Case::NoSpace {
            // Reserve all but one MiB of the 64 MiB test directory.
            let spare = ExtendedBlock::new(77, 63 << 20, StorageType::Ssd, FileType::File);
            t.store.open_block(&spare).unwrap();
        }
        if mode == Mode::Close {
            rt.block_on(t.bypass());
            *t.origin.counts.lock() = Default::default();
        }
        let written = rt.block_on(t.cold(1, mode));
        eprintln!(
            "V1 {mode:?} {case:?} block={} error={:?} source={:?}",
            written.block,
            written.result.as_ref().err(),
            t.origin.counts.lock()
        );
        if matches!(mode, Mode::Close | Mode::Disconnect | Mode::Change) {
            let stats = t.origin.counts.lock();
            assert_eq!(stats.heads, 2);
            assert_eq!(stats.rejected > 0, mode == Mode::Change);
            assert_eq!(stats.gets, stats.conditional + stats.rejected);
            assert_eq!(stats.ranges.len(), stats.conditional);
            let mut ranges = stats.ranges.clone();
            ranges.sort_by_key(|r| r.start);
            assert_eq!(ranges[0], 0..FRAME);
            assert!(ranges.windows(2).all(|r| r[0].end <= r[1].start));
            assert!(ranges.iter().all(|r| r.end <= t.origin.data.len()));
            if mode == Mode::Change {
                assert!(ranges.iter().map(|r| r.len()).sum::<usize>() < t.origin.data.len());
            }
        } else {
            t.origin.assert_single_copy();
        }
        if case == Case::NoSpace {
            assert!(written
                .result
                .as_ref()
                .err()
                .unwrap()
                .to_string()
                .contains("storage capacity"));
        }
        if mode == Mode::Expire {
            assert!(written.result.as_ref().is_err_and(timed_out));
        }
        t.finish(written, case);
        assert!(!t.fs.exists(TARGET).unwrap());
        if case == Case::NoSpace {
            assert!(t.store.get_raw_block_opt(77).unwrap().is_some());
            t.store.remove_block(77).unwrap();
        }
        // A replacement is not a retry of the old version. Use a fresh
        // miss only on the stable, unchanged mount and object.
        if !matches!(case, Case::Free | Case::Remount) && mode != Mode::Change {
            *t.origin.counts.lock() = Default::default();
            let next = rt.block_on(t.cold(4, Mode::Normal));
            t.origin.assert_single_copy();
            t.finish(next, Case::Publish);
        }
    });
}
