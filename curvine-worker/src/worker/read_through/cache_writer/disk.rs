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

//! Blocking side of the trial. The caller holds the master attempt and
//! the Fill (writer permit) until this call returns, even on cancellation.
use super::Fill;
use crate::block::{BlockMeta, BlockStore};
use curvine_error::{FsError, FsResult};
use curvine_model::{ExtendedBlock, FileType, StorageType};

fn compatible(policy: StorageType, device: StorageType) -> bool {
    matches!(device, StorageType::Ssd | StorageType::Hdd)
        && (policy == StorageType::Disk || device == policy)
}

#[cfg(test)]
#[derive(PartialEq)]
enum Fault {
    Short,
    Flush,
}

impl Fill {
    /// Only for fresh, private single-replica allocations. No rewrite/resume.
    pub fn write_block(
        &mut self,
        store: &BlockStore,
        worker: u32,
        block: &ExtendedBlock,
    ) -> FsResult<BlockMeta> {
        self.write_block_if(store, worker, block, || Ok(()))
    }

    /// Check the original read deadline between blocking operations. Never
    /// abandon a live syscall or release its writer permit on a timer.
    pub fn write_block_if(
        &mut self,
        store: &BlockStore,
        worker: u32,
        block: &ExtendedBlock,
        check: impl Fn() -> FsResult<()>,
    ) -> FsResult<BlockMeta> {
        let result = self.write_inner(
            store,
            worker,
            block,
            check,
            #[cfg(test)]
            None,
        );
        // Also close on admission/open errors, before the coordinator
        // starts reclaiming the allocation.
        self.rx.take();
        result
    }

    fn write_inner(
        &mut self,
        store: &BlockStore,
        worker: u32,
        block: &ExtendedBlock,
        check: impl Fn() -> FsResult<()>,
        #[cfg(test)] fault: Option<Fault>,
    ) -> FsResult<BlockMeta> {
        if self.rx.is_none()
            || worker != store.worker_id()?
            || block.len != self.length
            || block.file_type != FileType::File
            || !matches!(
                block.storage_type,
                StorageType::Disk | StorageType::Ssd | StorageType::Hdd
            )
        {
            return Err(FsError::invalid_argument("invalid fill allocation"));
        }
        check()?;
        let _lease = store
            .ordinary_write_lease(block.id)?
            .ok_or_else(|| FsError::invalid_argument("replication writer"))?;
        if store.get_raw_block_opt(block.id)?.is_some() {
            return Err(FsError::invalid_argument("fill block already exists"));
        }
        check()?;
        let pending = store.open_block(block)?;
        let mut uncertain = false;
        let result = (|| {
            if pending.id() != block.id
                || pending.is_final()
                || !compatible(block.storage_type, pending.storage_type())
            {
                return Err(FsError::invalid_argument("invalid fill placement"));
            }
            check()?;
            let mut writer = store.open_writer(&pending, 0)?;
            #[cfg(feature = "fault-injection")]
            crate::fault_point! {
            sync,
            name: "worker.read_through.disk_open",
            description: "Staged block is open but incomplete",
            context: { "block_id" => block.id, "pid" => std::process::id() as i64 },
            }

            let written = (|| -> FsResult<()> {
                self.consume(|pos, data| {
                    if writer.block_pos() != pos {
                        return Err(FsError::invalid_argument("fill cursor mismatch"));
                    }
                    #[cfg(test)]
                    let short = curvine_io::DataSlice::bytes(bytes::Bytes::from_static(b"x"));
                    #[cfg(test)]
                    let input = if fault == Some(Fault::Short) {
                        &short
                    } else {
                        data
                    };
                    #[cfg(not(test))]
                    let input = data;
                    check()?;
                    writer.write_region(input)?;
                    if writer.block_pos() != pos + data.len() as i64 {
                        return Err(FsError::invalid_argument("short fill write"));
                    }
                    Ok(())
                })?;
                #[cfg(test)]
                if fault == Some(Fault::Flush) {
                    return Err(FsError::invalid_argument("injected flush failure"));
                }
                check()?;
                writer.flush()?;
                check()?;
                writer.sync_data()?;
                check()?;
                if writer.block_pos() != block.len || writer.durable_len()? != block.len {
                    return Err(FsError::invalid_argument("fill extent mismatch"));
                }
                Ok(())
            })();
            uncertain = writer.has_uncertain_writes();
            written?;
            if uncertain {
                return Err(FsError::invalid_argument("uncertain fill write"));
            }
            let checksum = writer.take_checksum();
            drop(writer);
            check()?;
            store.finalize_block_with_checksum(block, checksum)?;
            check()?;
            let meta = store.get_block(block.id)?;
            if meta.id() != block.id
                || !meta.is_final()
                || meta.len() != block.len
                || !compatible(block.storage_type, meta.storage_type())
            {
                return Err(FsError::invalid_argument("invalid finalized fill"));
            }
            Ok(meta)
        })();
        if result.is_err() {
            // The stripe-locked abort rechecks Final. A lost finalize response
            // must never allow local cleanup to delete a committed block.
            if let Err(e) = store.abort_batch_write(block.id, uncertain) {
                if uncertain {
                    store.note_uncertain_unquarantined(block.id);
                }
                if store
                    .get_raw_block_opt(block.id)?
                    .is_some_and(|m| !m.is_final())
                {
                    store
                        .abort_batch_write(block.id, uncertain)
                        .map_err(|_| e)?;
                }
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_through::cache_writer::{FillBudget, Producer};
    use curvine_config::ClusterConf;
    use curvine_io::DataSlice;
    use std::sync::Arc;

    fn send(tx: Producer, pos: i64, last: bool) -> Option<Producer> {
        tx.prepare(pos, &DataSlice::from_str("data"), last)
            .unwrap()
            .sent()
    }

    #[test]
    fn read_through_disk_requires_complete_durable_fresh_block() {
        let root = std::env::temp_dir().join(curvine_runtime::common::Utils::uuid());
        let mut conf = ClusterConf::format();
        conf.worker.dir_reserved = "0".into();
        conf.worker.free_ratio = 0.0;
        conf.worker.data_dir = vec![format!("[SSD:1MB]{}", root.display())];
        let store = BlockStore::new("trial", &conf).unwrap();
        let worker = store.worker_id().unwrap();
        let b = Arc::new(FillBudget::default());
        let mut block = ExtendedBlock::new(10, 8, StorageType::Disk, FileType::File);
        for mode in [
            "short",
            "flush",
            "finalize",
            "cancel",
            "wrong-worker",
            "full",
            "success",
            "rewrite",
        ] {
            let full = mode == "full";
            block.len = if full { 2 << 20 } else { 8 };
            let (tx, mut fill) = b.try_start(block.len).unwrap();
            if full {
                let frame = DataSlice::bytes(vec![7; 1 << 20].into());
                let tx = tx.prepare(0, &frame, false).unwrap().sent().unwrap();
                assert!(tx.prepare(1 << 20, &frame, true).unwrap().sent().is_none());
            } else {
                let tx = send(tx, 0, false).unwrap();
                if mode != "cancel" {
                    assert!(send(tx, 4, true).is_none());
                }
            }
            if mode == "finalize" {
                store.set_force_transient_finalize_failure_for_test(true);
                store.set_force_transient_abort_failure_for_test(true);
            }
            let result = match mode {
                "short" => fill.write_inner(&store, worker, &block, || Ok(()), Some(Fault::Short)),
                "flush" => fill.write_inner(&store, worker, &block, || Ok(()), Some(Fault::Flush)),
                "wrong-worker" => fill.write_block(&store, worker.wrapping_add(1), &block),
                _ => fill.write_block(&store, worker, &block),
            };
            assert_eq!(b.in_use(), 0);
            assert!(b.try_start(1).is_none());
            drop(fill);
            assert!(b.try_start(1).is_some());
            assert_eq!(
                result.is_ok(),
                mode == "success",
                "{mode}: {:?}",
                result.err()
            );
            if matches!(mode, "success" | "rewrite") {
                let meta = store.get_block(block.id).unwrap();
                assert_eq!(meta.storage_type(), StorageType::Ssd);
                let mut reader = store.open_reader(&meta, 0, 8).unwrap();
                assert_eq!(
                    reader.read_region(false, 8).unwrap().as_slice(),
                    b"datadata"
                );
            } else {
                assert!(
                    store.get_raw_block_opt(block.id).unwrap().is_none(),
                    "{mode}"
                );
            }
        }
        // Simulate finalize returning after expiry. The local error path
        // must leave the Final replica for the Master's normal deletion.
        block.id += 1;
        let (tx, mut fill) = b.try_start(block.len).unwrap();
        let tx = send(tx, 0, false).unwrap();
        assert!(send(tx, 4, true).is_none());
        let result = fill.write_block_if(&store, worker, &block, || {
            if store
                .get_raw_block_opt(block.id)?
                .is_some_and(|m| m.is_final())
            {
                return Err(FsError::io(std::io::ErrorKind::TimedOut.into()));
            }
            Ok(())
        });
        assert!(matches!(result, Err(FsError::IO(e)) if e.kind() == std::io::ErrorKind::TimedOut));
        assert!(store.get_block(block.id).unwrap().is_final());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
