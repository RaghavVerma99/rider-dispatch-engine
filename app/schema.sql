CREATE TABLE IF NOT EXISTS actors (
  id uuid PRIMARY KEY,
  role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  email text UNIQUE,
  password_hash text,
  lat double precision,
  lng double precision
);

CREATE TABLE IF NOT EXISTS riders (
  actor_id uuid PRIMARY KEY REFERENCES actors(id),
  capacity int NOT NULL CHECK (capacity > 0),
  load int NOT NULL DEFAULT 0 CHECK (load >= 0 AND load <= capacity)
);

CREATE TABLE IF NOT EXISTS orders (
  id uuid PRIMARY KEY,
  customer_id uuid NOT NULL REFERENCES actors(id),
  restaurant_id uuid NOT NULL REFERENCES actors(id),
  rider_id uuid REFERENCES riders(actor_id),
  status text NOT NULL DEFAULT 'PLACED'
    CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING','PAID')),
  total bigint NOT NULL CHECK (total > 0),
  items jsonb NOT NULL,
  drop_lat double precision NOT NULL,
  drop_lng double precision NOT NULL,
  dispatch_round int NOT NULL DEFAULT 0,
  next_dispatch_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  ready_at timestamptz,
  accepted_at timestamptz,
  picked_up_at timestamptz
);

ALTER TABLE orders ADD COLUMN IF NOT EXISTS accepted_at timestamptz;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS picked_up_at timestamptz;

CREATE TABLE IF NOT EXISTS offers (
  id uuid PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  rider_id uuid NOT NULL REFERENCES riders(actor_id),
  round int NOT NULL,
  status text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending','accepted','expired','cancelled')),
  expires_at timestamptz NOT NULL,
  UNIQUE (order_id, rider_id, round)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_pending_offer ON offers(order_id) WHERE status='pending';
CREATE UNIQUE INDEX IF NOT EXISTS one_accepted_offer ON offers(order_id) WHERE status='accepted';
CREATE INDEX IF NOT EXISTS offers_rider ON offers(rider_id, status);
CREATE INDEX IF NOT EXISTS offers_expiry ON offers(expires_at) WHERE status='pending';
CREATE INDEX IF NOT EXISTS orders_dispatch ON orders(next_dispatch_at) WHERE status='READY' AND rider_id IS NULL;
CREATE INDEX IF NOT EXISTS orders_customer ON orders(customer_id, created_at);
CREATE INDEX IF NOT EXISTS orders_restaurant ON orders(restaurant_id, created_at);
CREATE INDEX IF NOT EXISTS orders_rider ON orders(rider_id) WHERE rider_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS order_events (
  id bigserial PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  type text NOT NULL,
  data jsonb NOT NULL DEFAULT '{}',
  at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS order_events_order ON order_events(order_id, at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  customer_id uuid NOT NULL,
  key text NOT NULL,
  request_hash text NOT NULL,
  response jsonb,
  PRIMARY KEY (customer_id, key)
);

CREATE TABLE IF NOT EXISTS webhook_events (
  id text PRIMARY KEY,
  received_at timestamptz NOT NULL DEFAULT now()
);
