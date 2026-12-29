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

//! Single-producer trial. Losing even one frame ends the fill.
use super::{Charge, Usage};
use bytes::Bytes;
use curvine_client_core::block::read_through_metrics as rt;
use curvine_client_core::block::read_through_tuning::Tuning;
use curvine_error::{FsError, FsResult};
use curvine_io::DataSlice;
use curvine_proto::READ_THROUGH_MAX_FRAME;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::mpsc;

mod disk;

#[cfg(test)]
const SLOTS: usize = 4;
#[cfg(test)]
const CAPACITY: usize = 4 << 20;

#[derive(Default)]
pub struct FillBudget {
    writer: Usage,
    bytes: Usage,
    tuning: Tuning,
    peak: AtomicUsize,
}

impl FillBudget {
    pub(super) fn tuned(tuning: Tuning) -> Self {
        Self {
            tuning,
            ..Default::default()
        }
    }
    pub(super) fn report(&self) {
        rt::gauge("worker_active_writers", self.writer.used());
        rt::gauge("worker_fill_bytes", self.in_use());
        rt::gauge("worker_peak_fill_bytes", self.peak_bytes());
    }
    pub fn peak_bytes(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    pub fn in_use(&self) -> usize {
        self.bytes.used()
    }

    pub(super) fn try_start(self: &Arc<Self>, length: i64) -> Option<(Producer, Fill)> {
        if length <= 0 {
            return None;
        }
        let (writer, slots) = self.tuning.with_limits(|limits| {
            if limits.pause_new {
                return None;
            }
            let writer = self.writer.reserve(1, limits.worker_writers).or_else(|| {
                rt::event("writer_full");
                None
            })?;
            Some((writer, limits.queue_frames))
        })?;
        let (tx, rx) = mpsc::channel(slots);
        Some((
            Producer {
                tx,
                budget: self.clone(),
            },
            Fill {
                rx: Some(rx),
                length,
                _writer: writer,
            },
        ))
    }
}

struct Chunk {
    offset: i64,
    data: Bytes,
    eof: bool,
    _bytes: Charge,
}

pub(super) struct Producer {
    tx: mpsc::Sender<Chunk>,
    budget: Arc<FillBudget>,
}

pub(super) struct Pending {
    slot: mpsc::OwnedPermit<Chunk>,
    budget: Arc<FillBudget>,
    chunk: Chunk,
}

impl Producer {
    // Take ownership: failure or cancellation cannot leave a reusable producer.
    pub(super) fn prepare(self, offset: i64, data: &DataSlice, eof: bool) -> Option<Pending> {
        if matches!(data, DataSlice::IOSlice(_))
            || !(1..=READ_THROUGH_MAX_FRAME as usize).contains(&data.len())
        {
            return None;
        }
        let slot = self
            .tx
            .try_reserve_owned()
            .map_err(|_| rt::event("queue_unavailable"))
            .ok()?;
        let bytes = self
            .budget
            .tuning
            .with_limits(|limits| self.budget.bytes.reserve(data.len(), limits.fill_mib << 20))
            .or_else(|| {
                rt::event("buffer_full");
                None
            })?;
        self.budget
            .peak
            .fetch_max(self.budget.in_use(), Ordering::Relaxed);
        Some(Pending {
            slot,
            budget: self.budget,
            chunk: Chunk {
                offset,
                data: Bytes::copy_from_slice(data.as_slice()),
                eof,
                _bytes: bytes,
            },
        })
    }
}

impl Pending {
    /// Only called after successful foreground delivery.
    pub(super) fn sent(self) -> Option<Producer> {
        let terminal = self.chunk.eof;
        let tx = self.slot.send(self.chunk);
        (!terminal).then_some(Producer {
            tx,
            budget: self.budget,
        })
    }
}

pub struct Fill {
    rx: Option<mpsc::Receiver<Chunk>>,
    length: i64,
    _writer: Charge,
}

impl Fill {
    /// Blocking writer only. Keep the bytes charged across the write callback.
    pub fn drain(&mut self, mut write: impl FnMut(i64, &[u8]) -> FsResult<()>) -> FsResult<()> {
        self.consume(|offset, data| write(offset, data.as_slice()))
    }

    fn consume(&mut self, mut write: impl FnMut(i64, &DataSlice) -> FsResult<()>) -> FsResult<()> {
        // Drop the queue on every exit, including a failed disk write.
        let mut rx = self
            .rx
            .take()
            .ok_or_else(|| FsError::invalid_argument("fill already consumed"))?;
        let mut offset = 0i64;
        while let Some(chunk) = rx.blocking_recv() {
            let Some(end) = offset.checked_add(chunk.data.len() as i64) else {
                break;
            };
            if chunk.offset != offset
                || chunk.data.is_empty()
                || end > self.length
                || chunk.eof != (end == self.length)
            {
                break;
            }
            write(offset, &DataSlice::Bytes(chunk.data))?;
            if chunk.eof {
                return Ok(());
            }
            offset = end;
        }
        Err(FsError::invalid_argument(
            "incomplete or discontinuous fill",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(n: usize) -> DataSlice {
        DataSlice::bytes(vec![1; n].into())
    }

    #[test]
    fn writer_is_held_after_drain_until_fill_drops() {
        use std::sync::mpsc::channel;
        use std::time::Duration;

        let budget = Arc::new(FillBudget::default());
        let (tx, mut fill) = budget.try_start(1).unwrap();
        assert!(tx.prepare(0, &data(1), true).unwrap().sent().is_none());
        let (drained, ready) = channel();
        let (release, wait) = channel();
        let limit = Duration::from_secs(5);
        let writer = std::thread::spawn(move || {
            fill.drain(|_, _| Ok(())).unwrap();
            drained.send(()).unwrap();
            wait.recv_timeout(limit).unwrap();
            drop(fill);
        });
        ready.recv_timeout(limit).unwrap();
        assert_eq!(budget.in_use(), 0);
        assert!(budget.try_start(1).is_none());
        release.send(()).unwrap();
        writer.join().unwrap();
        assert!(budget.try_start(1).is_some());
        assert_eq!(budget.in_use(), 0);
    }

    #[test]
    fn terminal_uses_last_slot_and_close_is_not_eof() {
        let b = Arc::new(FillBudget::default());
        for n in [1, SLOTS] {
            let (tx, mut rx) = b.try_start(n as i64).unwrap();
            let mut tx = Some(tx);
            for i in 0..n {
                tx = tx
                    .unwrap()
                    .prepare(i as i64, &data(1), i + 1 == n)
                    .unwrap()
                    .sent();
            }
            assert!(tx.is_none());
            let mut got = vec![];
            rx.drain(|_, bytes| {
                got.extend_from_slice(bytes);
                Ok(())
            })
            .unwrap();
            assert_eq!(got, vec![1; n]);
            assert_eq!(b.in_use(), 0);
        }
        for (offset, size, eof) in [
            (0, 1, false),
            (1, 1, true),
            (0, 2, false),
            (0, 3, true),
            (0, 1, true),
            (i64::MAX, 1, true),
        ] {
            let (tx, mut rx) = b.try_start(2).unwrap();
            drop(tx.prepare(offset, &data(size), eof).unwrap().sent());
            assert!(rx.drain(|_, _| Ok(())).is_err());
            assert_eq!(b.in_use(), 0);
        }
        let (tx, mut rx) = b.try_start(2).unwrap();
        let tx = tx.prepare(0, &data(1), false).unwrap().sent().unwrap();
        drop(tx.prepare(0, &data(1), true).unwrap().sent());
        assert!(rx.drain(|_, _| Ok(())).is_err());
    }

    #[test]
    fn full_or_cancelled_never_resumes() {
        let b = Arc::new(FillBudget::default());
        assert!(b.try_start(0).is_none());
        for n in [0, 1, 1 << 20, (1 << 20) + 1] {
            let (mut tx, mut rx) = b.try_start(5 * n as i64 + 1).unwrap();
            assert!(b.try_start(1).is_none());
            let frame = data(n);
            if n == 0 || n > 1 << 20 {
                assert!(tx.prepare(0, &frame, false).is_none());
            } else {
                for i in 0..SLOTS {
                    tx = tx
                        .prepare((i * n) as i64, &frame, false)
                        .unwrap()
                        .sent()
                        .unwrap();
                }
                // Free a queue slot but keep the writer's current bytes charged.
                let held = if n > 1 {
                    rx.rx.as_mut().unwrap().try_recv().ok()
                } else {
                    None
                };
                assert!(tx.prepare((SLOTS * n) as i64, &data(1), false).is_none());
                drop(held);
            }
            assert!(rx.drain(|_, _| Ok(())).is_err());
            assert_eq!(b.in_use(), 0);
        }
        assert_eq!(b.peak_bytes(), CAPACITY);
        let (tx, mut rx) = b.try_start(1).unwrap();
        let pending = tx.prepare(0, &data(1), true).unwrap();
        assert_eq!(b.in_use(), 1);
        drop(pending);
        assert_eq!(rx.rx.as_ref().unwrap().capacity(), SLOTS);
        assert!(rx.drain(|_, _| panic!()).is_err());
        assert_eq!(b.in_use(), 0);
    }
}
