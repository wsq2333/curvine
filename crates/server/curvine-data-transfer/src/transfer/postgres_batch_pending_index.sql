-- Optional. Run in a dedicated autocommit session with the store search_path.
-- On any error close the session and inspect the existing index before retrying.
-- Never replace an existing index automatically.
select pg_advisory_lock(2833, 'transfer_jobs'::regclass::oid::int);
create index concurrently transfer_jobs_batch_pending_order_idx
    on transfer_jobs (created_at, job_id)
    where state = 1 and owner = 'curvine:batch-load';
select pg_advisory_unlock(2833, 'transfer_jobs'::regclass::oid::int);
