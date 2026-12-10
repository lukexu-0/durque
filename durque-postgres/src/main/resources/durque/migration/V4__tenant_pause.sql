-- Pause only new admissions. Existing tenants keep their turn, credit and live leases.
alter table durque.tenants add column paused boolean not null default false;
