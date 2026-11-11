-- Existing executions remain runnable without a parent trace. Never persist tracing baggage.
alter table durque.runs add column traceparent text;

-- The wake-up query visits the earliest eligible deadline per bucket rather than refilling
-- the same bucket once for every queued job. The unbucketed range uses the same index.
create index bucket_deadlines on durque.steps (bucket, (coalesce(due_at, hedge_at)), run_id, name)
    where status in ('READY', 'COMPENSATION_READY') or (status = 'RUNNING' and hedge_at is not null);
