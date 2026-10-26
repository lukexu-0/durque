CREATE TABLE order_demo.reservations (
    run_id uuid PRIMARY KEY,
    tenant text NOT NULL,
    order_id text NOT NULL,
    state text NOT NULL CHECK (state IN ('RESERVED', 'RELEASED', 'SHIPPED', 'READY_FOR_PICKUP')),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
