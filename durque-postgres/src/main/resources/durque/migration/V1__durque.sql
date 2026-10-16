-- Flyway owns only this schema. Application effects execute with the caller's usual search_path.
create sequence durque.turns;

create table durque.tenants (
    name text primary key,
    weight integer not null default 1 check (weight between 1 and 100),
    max_in_flight integer not null default 1000 check (max_in_flight > 0),
    deficit bigint not null default 0,
    turn bigint not null default nextval('durque.turns')
);
create index tenant_rotation on durque.tenants (turn);

create table durque.buckets (
    name text primary key,
    capacity integer not null check (capacity > 0),
    tokens_per_second double precision not null check (tokens_per_second > 0),
    tokens double precision not null check (tokens between 0 and capacity),
    updated_at timestamptz not null default clock_timestamp()
);

-- A version becomes immutable on first submission, not on worker startup.
create table durque.definitions (
    workflow text not null,
    version integer not null check (version > 0),
    fingerprint text not null,
    primary key (workflow, version)
);

create table durque.runs (
    id uuid primary key default uuidv7(),
    tenant text not null references durque.tenants,
    workflow text not null,
    version integer not null,
    fingerprint text not null,
    request_key text not null,
    input text not null,
    status text not null check (status in ('RUNNING', 'SUCCEEDED', 'COMPENSATING', 'COMPENSATED', 'FAILED', 'COMPENSATION_FAILED')),
    revision bigint not null default 0,
    parent_id uuid references durque.runs,
    parent_revision bigint,
    created_at timestamptz not null default clock_timestamp(),
    updated_at timestamptz not null default clock_timestamp(),
    unique (tenant, request_key),
    foreign key (workflow, version) references durque.definitions,
    check ((parent_id is null) = (parent_revision is null))
);
create index runnable_versions on durque.runs (tenant, fingerprint, id)
    where status in ('RUNNING', 'COMPENSATING');
create index tenant_runs on durque.runs (tenant, id);

create table durque.steps (
    run_id uuid not null references durque.runs,
    name text not null,
    status text not null check (status in ('WAITING', 'READY', 'RUNNING', 'SUCCEEDED', 'SKIPPED', 'FAILED',
        'CANCELLED', 'COMPENSATION_READY', 'COMPENSATING', 'COMPENSATED', 'COMPENSATION_FAILED')),
    attempt integer not null default 0 check (attempt >= 0),
    output text,
    route text,
    checkpoint text,
    error text,
    due_at timestamptz,
    cost integer not null check (cost between 1 and 100),
    bucket text,
    speculate_ms bigint check (speculate_ms > 0),
    hedge_at timestamptz,
    primary key (run_id, name),
    check ((status in ('READY', 'COMPENSATION_READY')) = (due_at is not null)),
    check (hedge_at is null or status = 'RUNNING')
);
create index ready_deadlines on durque.steps ((coalesce(due_at, hedge_at)), run_id, name)
    where status in ('READY', 'COMPENSATION_READY') or (status = 'RUNNING' and hedge_at is not null);

create table durque.attempts (
    fence bigint generated always as identity primary key,
    run_id uuid not null,
    step text not null,
    attempt integer not null check (attempt > 0),
    worker text not null,
    speculative boolean not null,
    compensating boolean not null,
    status text not null check (status in ('ACTIVE', 'SUCCEEDED', 'FAILED', 'EXPIRED', 'REVOKED')),
    started_at timestamptz not null default clock_timestamp(),
    expires_at timestamptz not null,
    finished_at timestamptz,
    error text,
    foreign key (run_id, step) references durque.steps,
    unique (run_id, step, compensating, attempt, speculative),
    check (not (compensating and speculative)),
    check ((status = 'ACTIVE') = (finished_at is null))
);
create index live_step_leases on durque.attempts (run_id, step, expires_at) where status = 'ACTIVE';
create index expired_leases on durque.attempts (expires_at, run_id) where status = 'ACTIVE';
create unique index single_winner on durque.attempts (run_id, step, compensating) where status = 'SUCCEEDED';

-- The history header and only the steps changed at that revision commit together.
create table durque.history (
    run_id uuid not null references durque.runs,
    revision bigint not null,
    at timestamptz not null,
    status text not null,
    event text not null,
    step text,
    detail text,
    primary key (run_id, revision)
);
create table durque.step_history (
    run_id uuid not null,
    name text not null,
    revision bigint not null,
    status text not null,
    attempt integer not null,
    output text,
    route text,
    checkpoint text,
    error text,
    due_at timestamptz,
    primary key (run_id, name, revision),
    foreign key (run_id, revision) references durque.history
);

-- Keep token receipts across retries so a lost checkpoint acknowledgement is safe to replay.
create table durque.checkpoints (
    run_id uuid not null,
    step text not null,
    compensating boolean not null,
    token_hash bytea not null,
    revision bigint not null,
    primary key (run_id, step, compensating, token_hash),
    foreign key (run_id, step) references durque.steps
);
