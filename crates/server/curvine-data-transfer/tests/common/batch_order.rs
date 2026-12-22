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

use super::{
    admin_client, batch_manifest, test_store_url, transfer_job, LoadBatchStore,
    PostgresTransferStore, TransferState, TransferStore,
};

fn install(db: &mut postgres::Client) {
    // CREATE INDEX CONCURRENTLY must be a top-level statement.
    for stmt in include_str!("../../src/transfer/postgres_batch_pending_index.sql").split(';') {
        if !stmt.trim().is_empty() {
            db.batch_execute(stmt).unwrap();
        }
    }
}

fn enqueue(store: &PostgresTransferStore, name: &str) -> String {
    let (job, files) = batch_manifest(name, &[name]);
    store.admit(job, files, 1, true).unwrap().job_id
}

#[test]
fn ordered_admission_respects_capacity_order_and_cancel_after_restart() {
    let Some((url, _schema)) = test_store_url() else {
        return;
    };
    let store = PostgresTransferStore::open(&url).unwrap();
    store.configure(true).unwrap();
    let mut db = admin_client(&url).unwrap();
    store
        .create_or_get_by_request_id_checked(transfer_job("first", "/other"))
        .unwrap();
    store
        .acquire_runnable_transfer("ordinary", 60_000, 10, 2)
        .unwrap()
        .unwrap();
    store
        .create_or_get_by_request_id_checked(transfer_job("waiting", "/waiting"))
        .unwrap();
    let mut ids = ["a", "b", "c"].map(|name| enqueue(&store, name));
    ids.sort();
    install(&mut db);
    store.configure(true).unwrap();
    let peer = PostgresTransferStore::open(&url).unwrap();
    assert!(peer.configure(false).unwrap());
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            store.advance(2).unwrap();
        });
        barrier.wait();
        peer.advance(2).unwrap();
    });
    assert_eq!(store.count_executing_transfers().unwrap(), 2);
    assert_eq!(
        store.batch_metadata(&ids[0]).unwrap().state,
        TransferState::Running
    );
    assert_eq!(
        store.batch_metadata(&ids[1]).unwrap().state,
        TransferState::Pending
    );
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            assert!(store.request_cancel(&ids[1], 1, 20).unwrap());
        });
        barrier.wait();
        peer.advance(3).unwrap();
    });
    for _ in 0..4 {
        store.advance(3).unwrap();
    }
    assert_eq!(
        peer.batch_metadata(&ids[1]).unwrap().state,
        TransferState::Canceled
    );
    assert_eq!(
        peer.batch_metadata(&ids[2]).unwrap().state,
        TransferState::Running
    );
    assert_eq!(
        store.get_transfer("job-waiting").unwrap().unwrap().state,
        TransferState::Pending
    );
}

#[test]
fn missing_mismatched_and_legacy_indexes_keep_the_oldest_run_visible() {
    for kind in ["missing", "wrong", "legacy"] {
        let Some((url, _schema)) = test_store_url() else {
            return;
        };
        let store = PostgresTransferStore::open(&url).unwrap();
        store.configure(true).unwrap();
        let mut db = admin_client(&url).unwrap();
        let mut ids = ["a", "b"].map(|name| enqueue(&store, name));
        ids.sort();
        match kind {
            "legacy"=>install(&mut db),
            "wrong"=>db.batch_execute("create index transfer_jobs_batch_pending_order_idx on transfer_jobs(updated_at)").unwrap(),
            _=>{}
        }
        db.execute(
            "update transfer_jobs set owner='legacy' where job_id=$1",
            &[&ids[0]],
        )
        .unwrap();
        store.configure(true).unwrap();
        assert!(store.advance(1).unwrap());
        assert_eq!(
            store.batch_metadata(&ids[0]).unwrap().state,
            TransferState::Running
        );
    }
}
