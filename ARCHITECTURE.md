# Architecture

## 1. Overview
One deployable. PostgreSQL is the source of truth. Redis holds fast, rebuildable data: positions, the job stream, pub/sub and counters.

```mermaid
flowchart TB
  C[Customer] --> API
  R[Restaurant / Rider] --> API
  P[Payment provider] --> API
  API[HTTP API] --> PG[(PostgreSQL)]
  API -->|XADD job, GEOADD| RD[(Redis)]
  W[Dispatch worker + sweeper] -->|XREADGROUP, GEOSEARCH| RD
  W --> PG
  API -->|publish| RD
  RD -->|subscribe| SSE[SSE gateway]
  SSE --> C
```

## 2. Schema

```sql
CREATE TABLE IF NOT EXISTS actors (
  id uuid PRIMARY KEY, role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  email text UNIQUE, password_hash text, lat double precision, lng double precision);

CREATE TABLE IF NOT EXISTS riders (
  actor_id uuid PRIMARY KEY REFERENCES actors(id),
  capacity int NOT NULL CHECK (capacity > 0),
  load int NOT NULL DEFAULT 0, CHECK (load >= 0 AND load <= capacity));

CREATE TABLE IF NOT EXISTS orders (
  id uuid PRIMARY KEY,
  customer_id uuid NOT NULL REFERENCES actors(id),
  restaurant_id uuid NOT NULL REFERENCES actors(id),
  rider_id uuid REFERENCES riders(actor_id),
  status text NOT NULL DEFAULT 'PLACED'
    CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING','PAID')),
  total bigint NOT NULL CHECK (total > 0), items jsonb NOT NULL,
  drop_lat double precision NOT NULL, drop_lng double precision NOT NULL,
  dispatch_round int NOT NULL DEFAULT 0,
  next_dispatch_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(), ready_at timestamptz);

CREATE TABLE IF NOT EXISTS offers (
  id uuid PRIMARY KEY, order_id uuid NOT NULL REFERENCES orders(id),
  rider_id uuid NOT NULL REFERENCES riders(actor_id),
  round int NOT NULL,
  status text NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending','accepted','expired','cancelled')),
  expires_at timestamptz NOT NULL,
  UNIQUE (order_id, rider_id, round));
CREATE UNIQUE INDEX IF NOT EXISTS one_pending_offer ON offers(order_id) WHERE status='pending';
CREATE UNIQUE INDEX IF NOT EXISTS one_accepted_offer ON offers(order_id) WHERE status='accepted';
CREATE INDEX IF NOT EXISTS orders_rider ON orders(rider_id) WHERE status IN ('READY','PICKED_UP');
CREATE INDEX IF NOT EXISTS offers_rider ON offers(rider_id, status);
CREATE INDEX IF NOT EXISTS offers_expiry ON offers(expires_at) WHERE status='pending';
CREATE INDEX IF NOT EXISTS orders_dispatch ON orders(next_dispatch_at) WHERE status='READY' AND rider_id IS NULL;

CREATE TABLE IF NOT EXISTS order_events (
  id bigserial PRIMARY KEY, order_id uuid NOT NULL REFERENCES orders(id),
  type text NOT NULL, data jsonb NOT NULL DEFAULT '{}', at timestamptz NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS idempotency_keys (
  customer_id uuid NOT NULL, key text NOT NULL, request_hash text NOT NULL,
  response jsonb, PRIMARY KEY (customer_id, key));

CREATE TABLE IF NOT EXISTS webhook_events (
  id text PRIMARY KEY, received_at timestamptz NOT NULL DEFAULT now());
```

## 3. Redis keys

| Key | Type | Use |
| --- | --- | --- |
| `geo:riders` | GEO | positions |
| `riders:last_seen` | sorted set | offline detection |
| `dispatch:jobs` | stream, group `dispatchers` | orders needing an offer |
| `order:{id}` | pub/sub channel | tracking events |
| `rl:{route}:{actor}:{minute}` | counter with TTL | rate limits |

## 4. Flows

### Create order
1. Begin. `INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING RETURNING key`.
2. No row returned: read the stored one. Same hash: return its response. Different hash: 422.
3. Insert order, store the response on the key, commit.
A parallel duplicate waits on the unique key until the first commits.

### Mark ready
The ACCEPTED to READY update also sets `ready_at = now()` and `next_dispatch_at = now()`, so the sweeper finds the order even if the `XADD` after commit is lost.

### Offer (worker)
1. Read a job. `GEOSEARCH geo:riders FROMLONLAT <restaurant> BYRADIUS 5 km ASC` (no small COUNT cap: the nearest 50 may all be full while farther riders are free).
2. Drop riders with `last_seen` older than 60 s.
3. Begin. `SELECT ... FROM orders WHERE id=:o FOR UPDATE`. Stop unless READY, unassigned, no pending offer.
4. For each candidate not offered in this round:
   `UPDATE riders SET load=load+1 WHERE actor_id=:r AND load<capacity RETURNING actor_id`.
5. On success insert the offer with `expires_at = now() + interval '30 seconds'`, commit.
6. No candidate: increment `dispatch_round` if some riders were skipped only because they were already offered; set `next_dispatch_at = now() + 3 s`; commit.
7. `XACK`.

### Accept
1. Begin. Lock the order row.
2. If this offer is already accepted by this rider, return the same 200.
3. `UPDATE offers SET status='accepted' WHERE id=:offer AND order_id=:o AND rider_id=:r AND status='pending' AND expires_at > now()`. Zero rows: 409 OFFER_EXPIRED.
4. `UPDATE orders SET rider_id=:r WHERE id=:o AND rider_id IS NULL AND status='READY'`. Zero rows: roll back, 409.
5. Commit, then publish.

### Sweeper (every 1 s)
1. Each pending offer past `expires_at`, one transaction each: mark expired only if still pending, then `load = load - 1`.
2. READY, unassigned, no pending offer, `next_dispatch_at <= now()`, oldest `ready_at` first: push `next_dispatch_at` forward and `XADD` with `MAXLEN ~ 10000`. This also recovers lost jobs.
3. Remove riders silent over 60 s from `geo:riders`.

### Cancel
Lock order, conditional update to CANCELLED, mark a pending offer cancelled and release its slot, or release the assigned rider's slot.

### Deliver
Conditional update PICKED_UP to DELIVERED by the assigned rider, then `load = load - 1` in the same transaction.

### Location ping
`GEOADD`, `ZADD last_seen`, then publish to each active order of this rider. Cache the rider's active order ids in Redis, or query the indexed table; do not write positions to Postgres.

### Tracking (SSE)
Authorize, subscribe to `order:{id}` first, then send a `snapshot` read from the database, so no event falls in the gap. Events: `snapshot`, `status`, `location`, `eta`. Heartbeat every 15 s. Close after DELIVERED or CANCELLED. A stream must never hold a database connection while idle.

### Payment webhook
1. Raw bytes. Parse `t` and `v1`. Constant-time compare (401). `abs(now - t) > 300` (400).
2. Begin. Insert event id; if it exists return `{"status":"duplicate"}`.
3. Lock order; amount must equal total (422, roll back).
4. Set PAID, add event, commit.

### Support
Authenticate customer, resolve the order (given id, else latest open one), read facts through tools scoped to that customer, classify delay in code, ask the LLM only to phrase it, validate, fall back to a template.

### Lenient input
The order body is not confirmed by the brief. Require `restaurant_id` (also accept `restaurantId`) and at least one item. `delivery` is optional and defaults to the customer's stored location, else the restaurant's. Eval actors get the `near` location and no password, so creating hundreds does no hashing.

## 5. ETA
`minutes = haversine_km * 1.3 / 20 * 60` (road factor and speed are assumptions, set by env).
Before pickup: `max(rider to restaurant, prep remaining) + restaurant to customer`. After pickup: rider to customer. No rider yet: `max(prep remaining, assumed 5 min pickup) + restaurant to customer`, marked `"estimated": true`, so an open order always has an ETA.

## 6. Failure behaviour

| Failure | Result |
| --- | --- |
| Worker crashes mid-job | Transaction rolls back; sweeper requeues |
| Redis restarts | Positions rebuild from pings within seconds; sweeper recreates jobs (create the stream group again on NOGROUP) |
| Postgres down | Writes fail with 503; nothing is assigned |
| LLM down or slow (over 5 s) | Template answer |
| Two app instances | Safe: locks and constraints live in Postgres |

## 7. Scaling notes
The test load is 2.5 orders a second. At 10,000 riders pinging every 5 s it is 2,000 pings a second: pipeline writes, then split GEO keys by city or geohash, then Redis Cluster. Dispatch scales by adding stream consumers. SSE scales horizontally because events travel through pub/sub.

## 8. Configuration
`DATABASE_URL, REDIS_URL, JWT_SECRET, PAYMENT_WEBHOOK_SECRET, ENABLE_EVAL, ADMIN_EMAIL, ADMIN_PASSWORD, DISPATCH_RADIUS_KM=5, OFFER_TTL_S=30, RIDER_SPEED_KMH=20, ROAD_FACTOR=1.3, LLM_BASE_URL, LLM_API_KEY, LLM_MODEL`
