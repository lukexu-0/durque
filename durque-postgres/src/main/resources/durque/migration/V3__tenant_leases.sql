-- A quota check must depend on a tenant's live slots, not its entire run history.
-- Only live rows need backfilling. The tenant of a run is immutable.
alter table durque.attempts add column tenant text;
update durque.attempts a set tenant = r.tenant from durque.runs r
where a.run_id = r.id and a.status = 'ACTIVE';

-- During an in-place upgrade a previous worker may still insert the old row shape.
create function durque.supply_lease_tenant() returns trigger language plpgsql as $$
begin
    select tenant into strict new.tenant from durque.runs where id = new.run_id;
    return new;
end
$$;
create trigger supply_lease_tenant before insert on durque.attempts
    for each row when (new.tenant is null) execute function durque.supply_lease_tenant();

create index tenant_leases on durque.attempts (tenant, expires_at) where status = 'ACTIVE';

-- Preserve fractional progress over arbitrary sequences of debits and policy updates.
alter table durque.buckets
    alter column tokens type numeric using tokens::numeric,
    alter column tokens_per_second type numeric using tokens_per_second::numeric;
