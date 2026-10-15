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
