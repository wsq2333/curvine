# Best-effort batch Load for read caches

Use batch Load to warm a Curvine read cache from immutable UFS files when the workload can tolerate some files staying cold. UFS holds the source data. On a mount that permits direct UFS reads, an uncached file can be read from UFS while its background fill is pending or after the fill fails. This still requires UFS to be available and readable. A workload that requires every file to be hot should check the manifest job before starting.

## Enabling batch Load

### Prepare PostgreSQL

All standalone Transfer instances must use the same database and schema. On first startup with batch Load enabled, Transfer creates six `transfer_load_*` tables, their sequences and indexes, and the functions and triggers used for cleanup and progress reporting. It installs them in one transaction under a PostgreSQL advisory lock. If the Transfer role can create these objects and alter the tables it owns, enabling the flag is sufficient.

For a DBA-managed rollout, initialize the ordinary Transfer store first so `transfer_jobs` exists. For a **fresh batch schema**, run the following once from the repository root, before starting batch-enabled endpoints. Connect as the schema migration role with the same database and search path as Transfer. Use all three scripts from the deployed revision.

```sh
sql_dir=crates/server/curvine-data-transfer/src/transfer
psql -X --set=ON_ERROR_STOP=1 --single-transaction \
  --file="$sql_dir/postgres_batch_load.sql" \
  --file="$sql_dir/postgres_batch_activity.sql" \
  --file="$sql_dir/postgres_batch_summary_delay.sql"
```

If a separate role owns these objects, grant the Transfer role schema usage, read/write access to the new tables, and usage on their sequences. Its existing base-store startup permissions still apply.

Transfer checks existing installations under the schema lock at startup, including when draining with batch Load disabled. For a DBA-managed upgrade, use the owning role before restarting Transfer. Apply only the missing scripts in order in a single transaction. Run `postgres_batch_activity.sql` if `transfer_load_files.cancel_retry` is absent, then `postgres_batch_summary_delay.sql` if `transfer_load_maintenance.summary_delay_ms` is absent. The latter replaces the wake function and keeps the existing trigger. Do not replay the initial schema or recreate triggers.

### Configure Transfer and clients

Upgrade the standalone Transfer endpoints that share the PostgreSQL store before enabling batch Load. Enable it on the submitting clients as well. New manifest replay requires a batch-aware endpoint. To stop admitting batches, disable the option and keep an upgraded Transfer instance available to drain accepted work.

```toml
[transfer]
enable_batch_load = true   # defaults to false
batch_size = 256           # maximum files per execution batch
client_batch_size = 32     # maximum cold-read hints per client batch
```

### Adjust the batch summary delay

The default delay is 500 milliseconds. To change it for all Transfer instances sharing this schema, connect to the same database and search path and run the following statement. Check that it returns one row.

```sql
UPDATE transfer_load_maintenance
SET summary_delay_ms = 100
WHERE singleton
RETURNING summary_delay_ms;
```

The value is a nonnegative integer in milliseconds. It persists across restarts. After commit, new progress and completion updates use the new delay. A wake can bring a scheduled check forward but never postpone it. Changing the setting alone leaves existing deadlines intact. Set it back to 500 to restore the default.

Zero makes affected summaries eligible immediately. The scheduler still has to poll and process them. Smaller delays can increase database work. This setting does not change ordinary scheduling, retries, or cancellation.

## What happens when a fill fails?

- **Cold read.** Auto-cache submits a background hint. A busy client can drop the hint, or the copy can exhaust its retries. The foreground UFS read can still succeed, and a later miss can trigger another fill.
- **Explicit prewarm.** A file list produces one queryable job. Successful files remain usable if another file fails. A finished job reports `Completed` when no file failed, `PartialSuccess` when failures coexist with loaded or skipped files, and `Failed` when every file failed. Inspect the task results to identify missing files before relying on full cache coverage.
- **Cancellation.** A copy continues while another active job needs it. When the last consumer cancels, Transfer retries Worker cancellation until a terminal report or lease expiry. After expiry a partitioned Worker or delayed submission may still publish the old copy. Confirm the old Worker has stopped, or choose a distinct target, before reusing the path for different content or copy options.

## Measure batch Load latency

Use the histogram `transfer_batch_duration_us{operation,phase,result}` on each
Transfer instance. Operations and phases have fixed labels.

| Operation | Phase | Measurement |
| --- | --- | --- |
| `hints` | `handler`, `prepare` | Handler including decode and response construction, and the nested validation and hint request assembly. Neither measures time queued on the connection before dispatch. |
| `submit`, `advance` | `call`, `queue`, `worker` | Caller wait, time until a PostgreSQL worker starts the closure, and closure execution. A full maintenance tick includes work outside admission. |
| `submit`, `advance` | `transaction`, `gate_wait`, `gate_held`, `write`, `commit` | Gated transaction, gate acquisition, approximate time from successful acquisition to transaction return including commit or rollback, writes, and commit call. |
| `submit` | `idempotency`, `conflicts` | Lookup of a previous request and the target conflict query. |
| `advance` | `select` | Selection of a pending job under the gate. |

The usual results are `ok` and `error`. The transaction and gate-held phases
distinguish a committed `replay` from a new submission and an `empty`
admission from a successful claim. Maintenance skips the gated transaction
when no batch is pending or all shared slots appear busy. These skips do
not count as empty admissions. An empty transaction means that the gated
recheck found no eligible candidate or no remaining capacity.
The caller also distinguishes `full`, `stopped`, `timeout` and a
`dropped` reply channel. Only started closures report queue time
(`result="started"`). A caller timeout can coexist with a successful commit.

The histogram `transfer_batch_items{operation,kind}` records `received` and
`accepted` files per decoded hints RPC (including replays, zero accepted on
error), `conflict_rows` returned per successful query after excluding exact
same-domain source and target matches, and `terminal_jobs` per completed
summary check, including idle checks. Do not add nested phase durations or
subtract percentiles. For mean batch submission gate time in milliseconds use

```promql
sum(rate(transfer_batch_duration_us_sum{operation="submit",phase="gate_wait",result="ok"}[5m]))
/ sum(rate(transfer_batch_duration_us_count{operation="submit",phase="gate_wait",result="ok"}[5m]))
/ 1000
```

### Optional ordered admission index

For deep Batch Load queues, run [the index script](../crates/server/curvine-data-transfer/src/transfer/postgres_batch_pending_index.sql)
using a dedicated psql session with ON_ERROR_STOP, autocommit and the store's
search path. Schedule the concurrent build for a low I/O window. Inspect
pg_index.indisvalid and pg_get_indexdef for any existing index of this name
before retrying. The script never drops an index. Only use writers reserving
the owner `curvine:batch-load` throughout the rollout.

Restart the pool after the build. Configuration checks the index and pending
owners once. Missing, invalid or unexpected definitions and legacy owners
retain the original admission query. Both paths check capacity under the same
gate, including ordinary jobs. To roll back, use the previous application and
optionally run `DROP INDEX CONCURRENTLY transfer_jobs_batch_pending_order_idx`
in a separate maintenance window after verifying its identity.

### Batch source path cache

Only when accepting new Batch Load requests does the store try to add a nullable
`source_root` column and a trigger to `transfer_load_runs` in one transaction.
The template is authoritative. New writes, including older clients, derive
the value on insert or template changes. Disabling submissions skips cache
installation and validation while retaining existing objects for other pools.
Draining still supports ordered admission. Existing rows are read from the
template until they leave the queue. No bulk rewrite is required.

Optional index and source cache checks wait up to 250 ms per lock and
allow 2 seconds per SQL statement. Shorter database limits still apply.
These transaction-local limits do not bound the full startup sequence
or change ordinary scheduler timeouts. If privileges or locks
prevent installation, or the column, trigger or populated active roots fail
validation, the pool logs a warning and uses template parsing. Check the
schema and repair stale values with the correct trigger enabled before
restarting all pools. Do not disable triggers, bypass them during imports or
modify the schema while readers are live. Rolling back the application can
leave both objects in place. Remove them only after all upgraded readers
stop, dropping the trigger before its function and the column.

### Batch queries after PostgreSQL reconnect

A replacement connection invalidates both query choices for its pool.
The next Batch submission or eligible admission checks the corresponding
schema in a read-only transaction before taking the gate. Other requests
use the compatibility query while that check runs. A failed optional check
keeps that query until reconfiguration or another reconnect. Reconnect
does not install Batch objects. Restart with submissions enabled to install
a missing source cache.

If a cached conflict query encounters a missing column, the transaction
fails and disables that choice for this generation. Retry with the same
request ID. No write is replayed automatically. Keep all connections on
the same writable database and schema, including during failover.
