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
