-- A quota check must depend on a tenant's live slots, not its entire run history.
-- Only live rows need backfilling. The tenant of a run is immutable.
alter table durque.attempts add column tenant text;
