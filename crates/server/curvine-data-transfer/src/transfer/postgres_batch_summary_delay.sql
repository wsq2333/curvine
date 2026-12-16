-- Run after postgres_batch_activity.sql, in the same migration transaction.
-- Keep the existing trigger binding and any deadlines that are already scheduled.
alter table transfer_load_maintenance add column summary_delay_ms integer
    not null default 500 check (summary_delay_ms >= 0);

-- One wake per affected run per statement. File lease renewals with identical
-- progress do not wake a summary. Lock shared runs in the same order.
create or replace function transfer_load_wake_runs() returns trigger language plpgsql as $$
begin
    if not exists(select 1 from new_files) then
        return null;
    end if;
    with changed as (
        select n.id from new_files n join old_files o using(id)
        where (n.state>=3,n.skipped,n.bytes,n.total_bytes) is distinct from
              (o.state>=3,o.skipped,o.bytes,o.total_bytes)
    ), wake as (
        -- The uncorrelated lookup is shared by all runs in this statement.
        select r.job_id, r.next_check,
               now() + interval '1 millisecond' * coalesce(
                   (select summary_delay_ms from transfer_load_maintenance where singleton), 500
               ) as deadline
        from transfer_load_runs r
        where r.job_id in (select m.job_id from transfer_load_members m join changed c on c.id=m.file_id)
        and exists(select 1 from transfer_jobs j where j.job_id=r.job_id and j.state=4)
        order by r.job_id for update of r
    )
    update transfer_load_runs r set next_check=wake.deadline
    from wake where r.job_id=wake.job_id and wake.next_check>wake.deadline;
    -- Claim takes a batch lock before its files. Skip a busy batch here;
    -- its next due claim recomputes ready_at from the committed files.
    with exhausted as (
        select b.id from transfer_load_batches b where b.id in (
            select n.batch_id from new_files n join old_files o using(id)
            where n.state>=3 and o.state<3
        ) and not exists(select 1 from transfer_load_files f where f.batch_id=b.id and f.state in (1,2))
        order by b.id for update skip locked
    )
    update transfer_load_batches b set ready_at='infinity' from exhausted e where b.id=e.id;
    return null;
end
$$;
