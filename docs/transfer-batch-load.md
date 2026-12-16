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
