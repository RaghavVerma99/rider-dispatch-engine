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
`app/schema.sql` is applied statement by statement at startup and is idempotent. Its tables are:
- `actors`: customer, restaurant, rider and admin accounts, with unique email, password hash and optional lat/lng.
- `riders`: one row per rider actor, `capacity > 0`, and `0 <= load <= capacity` enforced by a CHECK.
- `orders`: status lifecycle `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` or `CANCELLED`, payment status `PENDING/PAID`, integer `total`, `items`, drop coordinates, dispatch round/next attempt and timestamps (`created_at`, `ready_at`, `accepted_at`, `picked_up_at`).
- `offers`: `pending/accepted/expired/cancelled`, `expires_at`, unique `(order_id, rider_id, round)`, plus partial unique indexes for one pending and one accepted offer per order.
- `order_events`, `idempotency_keys` keyed by `(customer_id, key)`, and `webhook_events` keyed by event id.

Supporting indexes cover rider offers/expiry, ready unassigned orders, customer and restaurant order history, rider active orders and order event history.

## 3. Redis keys

| Key | Type | Use |
| --- | --- | --- |
| `geo:riders` | GEO | positions |
| `riders:last_seen` | sorted set | offline detection |
| `dispatch:jobs` | stream, group `dispatchers` | orders needing an offer |
| `sweeper:ready_orders` | set | READY unassigned order ids that gate sweeper DB work |
| `sweeper:instance:*` | string | per-process key; missing key triggers state reconcile after Redis restart |
| `order:{id}` | pub/sub channel | tracking events |
| `rl:{route}:{actor}:{minute}` | counter with TTL | rate limits |

## 4. Flows

### Create order
1. Compute total and request hash; begin; verify the restaurant actor exists.
2. `INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING RETURNING key`.
3. Loser reads the stored row: same hash returns the stored response; different hash returns 422 `IDEMPOTENCY_KEY_REUSED`. Winner inserts the PLACED/PENDING order, records a `created` event, stores the response on the key and commits.
A parallel duplicate waits on the unique key until the first commits.

### Mark ready
The ACCEPTED to READY update also sets `ready_at = now()` and `next_dispatch_at = now()`, so the sweeper finds the order even if the `XADD` after commit fails.

### Offer (worker)
1. Read a job with `XREADGROUP`. Begin a transaction and lock the order row (`SELECT ... FOR UPDATE OF o`). Stop unless READY, unassigned and with no pending offer.
2. `GEOSEARCH geo:riders FROMLONLAT <restaurant> BYRADIUS <DISPATCH_RADIUS_KM> km ASC COUNT 50`. Drop invalid ids and riders with `last_seen` older than 60 s; skip riders already offered in this round.
3. For each candidate not at capacity: `UPDATE riders SET load=load+1 WHERE actor_id=:r AND load<capacity RETURNING actor_id`.
4. On the first successful reserve, insert the offer with `expires_at = now() + offer_ttl_s`, record `offer_created`, clear `next_dispatch_at`, commit and return.
5. No candidate: increment `dispatch_round` only if some riders were skipped because they were already offered this round; set `next_dispatch_at = now() + 3 s`; commit.
6. The worker `XACK`s the message in a `finally` block, including after a failed job.

### Accept
1. Verify the offer exists and belongs to the rider; begin; lock the order row, then the offer row.
2. If this offer is already accepted by this rider, return the same 200.
3. `UPDATE offers SET status='accepted' WHERE id=:offer AND order_id=:o AND rider_id=:r AND status='pending' AND expires_at > now()`. Zero rows: 409 `OFFER_EXPIRED`.
4. `UPDATE orders SET rider_id=:r, next_dispatch_at=NULL WHERE id=:o AND rider_id IS NULL AND status='READY'`. Zero rows: roll back, 409 `ILLEGAL_TRANSITION`.
5. Commit, then publish a status event. A missed publish is logged and does not fail the committed accept.

### Sweeper (every 1 s)
`READY` unassigned orders are tracked in `sweeper:ready_orders`. Entries are added when an order becomes READY and removed on accept, cancel, pickup or delivery; a failed Redis update marks the state dirty so the sweeper reconciles it. On startup, after a Redis restart/flush, or after a dirty marker it reconciles the set from Postgres once. While the set is empty the sweeper only cleans offline riders in Redis and does not query Postgres.
1. Prune tracked ids that are no longer READY and unassigned.
2. Each pending offer past `expires_at` (up to 200), one transaction each: lock the order, mark the offer expired only if still pending, release one slot, record `offer_expired`, and make a still-READY unassigned order eligible immediately.
3. READY, unassigned, no pending offer, `next_dispatch_at <= now()` (up to 200, ordered by `next_dispatch_at`): push `next_dispatch_at` forward by 3 s with a conditional update and `XADD` with `MAXLEN ~ 10000` only when the update wins. This also recovers lost jobs.
4. Remove riders silent over 60 s from `geo:riders` and `riders:last_seen`.

### Cancel
Customer may cancel PLACED or ACCEPTED; restaurant and admin may cancel before PICKED_UP. Lock the order, apply the conditional update to CANCELLED, then cancel a pending offer and release its slot, or release the assigned rider's slot.

### Deliver
Conditional update PICKED_UP to DELIVERED by the assigned rider, then `load = load - 1` in the same transaction.

### Location ping
Rider-only and own-id only. Read active order ids from `orders`, then in one Redis pipeline `GEOADD geo:riders`, `ZADD riders:last_seen` and publish a location event to each active order channel. Positions are never written to Postgres.

### Tracking (SSE)
Authorize with a short database session that closes before streaming. Before sending HTTP response headers, subscribe to `order:{id}` with the separate pub/sub Redis pool, then read the database snapshot, so no event falls in the gap. If initial Redis access fails, return a standard 503 error instead of an empty 200 stream. Events: `snapshot`, `status`, `location`, `eta`. Status events refetch the order from the database; location events update the rider position and ETA. Heartbeat every 15 s. Close after DELIVERED or CANCELLED. A stream never holds a database connection while idle.

### Payment webhook
1. Read the raw body. Parse `t` and `v1`; constant-time compare HMAC-SHA256 (401 `BAD_SIGNATURE`). Reject `abs(now - t) > 300` with 400 `STALE_SIGNATURE`. Unknown event types return `{"status":"ignored"}` before touching the database.
2. Begin. Insert the event id; if it exists, return `{"status":"duplicate"}`.
3. Lock the order; a missing order is 404 and a different amount is 422 (roll back).
4. Set PAID only while PENDING, record a payment event, commit and publish. A missed publish is logged without failing the webhook.

### Support
Authenticate the customer and enforce the rate limit. Resolve the order (given id, else latest open order) through SQL scoped to that customer; classify delay in code; ask the configured LLM only to phrase the facts, with a 5 s timeout. Use the LLM answer only if it mentions the database status and no other status; otherwise fall back to the template. Support never writes data.

### Eval actors
When `ENABLE_EVAL` is true, `POST /api/eval/actors` creates the requested restaurants, riders and customers near the given point, hashes one shared password once, and returns actor ids/tokens. Riders appear for dispatch once they ping.

## 5. ETA
`minutes = haversine_km * ROAD_FACTOR / RIDER_SPEED_KMH * 60` (defaults: road factor 1.3, speed 20 km/h).
Before pickup with a known rider position: `max(rider to restaurant, prep remaining) + restaurant to customer`. After pickup: rider to customer. With no assigned rider or no rider position: `max(prep remaining, assumed 5 min pickup) + restaurant to customer`, marked `"estimated": true`. Prep time defaults to 15 min from `accepted_at`. Closed orders return 0 with `ORDER_CLOSED`.

## 6. Failure behaviour

| Failure | Result |
| --- | --- |
| Worker crashes mid-job | Transaction rolls back; message is unacked; sweeper requeues the READY order |
| Redis restarts | Worker catches `NOGROUP` and recreates the stream group; sweeper detects its missing instance key, reconciles READY orders and requeues them even if an `XADD` failed; positions rebuild from pings within 5 s; missed post-commit status/payment publishes are logged |
| Postgres down | Requests fail with 500 `INTERNAL_ERROR`; nothing is assigned; `/healthz` checks only Redis and still returns 200 `{"status":"ok","redis":"ok"}`, or 503 `{"status":"unhealthy"}` if Redis is down |
| LLM down or slow (over 5 s) | Template answer |
| Two app instances | Safe: locks and constraints live in Postgres; the Redis stream consumer group shares jobs |

## 7. Configuration
`DATABASE_URL` accepts `postgresql://` or `postgres://` and is converted to `postgresql+asyncpg://`; `sslmode` becomes asyncpg's `ssl` connect argument and `channel_binding` is dropped because asyncpg does not implement SCRAM channel binding. `/` redirects to `/docs`; `/healthz` never queries Postgres. The Docker image reads `PORT` and listens on `0.0.0.0`.

`DATABASE_URL`, `DB_POOL_SIZE=5`, `DB_MAX_OVERFLOW=10`, `REDIS_URL`, `REDIS_MAX_CONNECTIONS=100`, `REDIS_PUBSUB_MAX_CONNECTIONS=200`, `JWT_SECRET`, `JWT_TTL_SECONDS=86400`, `PAYMENT_WEBHOOK_SECRET`, `ENABLE_EVAL=false`, `ADMIN_EMAIL`, `ADMIN_PASSWORD`, `DISPATCH_RADIUS_KM=5`, `OFFER_TTL_S=30`, `RIDER_SPEED_KMH=20`, `ROAD_FACTOR=1.3`, `PREP_TIME_MIN=15`, `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MODEL`, `RATE_LIMIT_PER_MIN=30`, `PORT=8000`. Blank values in `.env` are ignored and use the defaults.
