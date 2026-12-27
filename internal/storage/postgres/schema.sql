CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL UNIQUE,
    request_hash BYTEA NOT NULL,
    status TEXT NOT NULL,
    total NUMERIC(12,2) NOT NULL CHECK (total > 0),
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    restaurant_lat DOUBLE PRECISION NOT NULL CHECK (restaurant_lat BETWEEN -90 AND 90),
    restaurant_lng DOUBLE PRECISION NOT NULL CHECK (restaurant_lng BETWEEN -180 AND 180),
    delivery_lat DOUBLE PRECISION CHECK (delivery_lat BETWEEN -90 AND 90),
    delivery_lng DOUBLE PRECISION CHECK (delivery_lng BETWEEN -180 AND 180),
    CHECK ((delivery_lat IS NULL AND delivery_lng IS NULL) OR (delivery_lat IS NOT NULL AND delivery_lng IS NOT NULL)),
    load INTEGER NOT NULL CHECK (load > 0),
    rider_id TEXT,
    rider_lat DOUBLE PRECISION,
    rider_lng DOUBLE PRECISION,
    payment_status TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_lat DOUBLE PRECISION;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_lng DOUBLE PRECISION;

-- Upgrade original orders while holding the migration advisory lock.
ALTER TABLE orders DROP CONSTRAINT IF EXISTS orders_status_check;
UPDATE orders SET status=CASE status WHEN 'created' THEN 'PLACED'
    WHEN 'preparing' THEN 'ACCEPTED' WHEN 'assigned' THEN 'READY'
    ELSE upper(status) END WHERE status<>upper(status);
ALTER TABLE orders ADD CONSTRAINT orders_status_check CHECK
    (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED'));

CREATE INDEX IF NOT EXISTS orders_status_created_idx ON orders (status, created_at);
CREATE INDEX IF NOT EXISTS orders_rider_status_idx ON orders (rider_id, status) WHERE rider_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS riders (
    id TEXT PRIMARY KEY,
    token_hash BYTEA NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    used_capacity INTEGER NOT NULL DEFAULT 0 CHECK (used_capacity >= 0 AND used_capacity <= capacity),
    lat DOUBLE PRECISION,
    lng DOUBLE PRECISION,
    location_at TIMESTAMPTZ,
    CHECK ((lat IS NULL AND lng IS NULL AND location_at IS NULL) OR
           (lat IS NOT NULL AND lng IS NOT NULL AND lat BETWEEN -90 AND 90 AND lng BETWEEN -180 AND 180 AND location_at IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS riders_geo_idx ON riders USING gist (point(lng,lat)) WHERE location_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS riders_dispatch_idx ON riders (location_at, used_capacity, capacity);

CREATE TABLE IF NOT EXISTS restaurants (
    id TEXT PRIMARY KEY,
    token_hash BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE restaurants ADD COLUMN IF NOT EXISTS lat DOUBLE PRECISION;
ALTER TABLE restaurants ADD COLUMN IF NOT EXISTS lng DOUBLE PRECISION;

CREATE TABLE IF NOT EXISTS customers (
    id TEXT PRIMARY KEY,
    token_hash BYTEA NOT NULL,
    lat DOUBLE PRECISION,
    lng DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS offers (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(id),
    rider_id TEXT NOT NULL REFERENCES riders(id),
    load INTEGER NOT NULL CHECK (load > 0),
    status TEXT NOT NULL CHECK (status IN ('pending','accepted','expired')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS offers_one_active_per_order_idx
    ON offers (order_id) WHERE status IN ('pending','accepted');
CREATE INDEX IF NOT EXISTS offers_rider_pending_idx ON offers (rider_id, expires_at) WHERE status='pending';
CREATE INDEX IF NOT EXISTS offers_expiration_idx ON offers (expires_at) WHERE status='pending';
CREATE INDEX IF NOT EXISTS offers_previous_idx ON offers (order_id, expires_at DESC) WHERE status='expired';

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    order_id TEXT PRIMARY KEY REFERENCES orders(id),
    state TEXT NOT NULL DEFAULT 'queued' CHECK (state IN ('queued','processing','done')),
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ,
    lease_token TEXT,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE dispatch_jobs ADD COLUMN IF NOT EXISTS lease_token TEXT;

ALTER TABLE dispatch_jobs ADD COLUMN IF NOT EXISTS ready_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS dispatch_jobs_claim_idx
    ON dispatch_jobs (available_at, updated_at) WHERE state <> 'done';

CREATE TABLE IF NOT EXISTS payment_events (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(id),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE payment_events ADD COLUMN IF NOT EXISTS amount_cents BIGINT;
UPDATE payment_events p SET amount_cents=(o.total*100)::bigint
    FROM orders o WHERE o.id=p.order_id AND p.amount_cents IS NULL;
ALTER TABLE payment_events ALTER COLUMN amount_cents SET NOT NULL;
