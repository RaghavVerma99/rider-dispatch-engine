# Decision log

Format: decision, reason, what we give up. Add an entry when you change one.

## D1. One deployable, modular
Reason: one deploy, one log, less to break. Cost: API and worker scale together.

## D2. FastAPI, PostgreSQL, Redis
Reason: OpenAPI at `/docs` built in, async SSE, familiar tools. Cost: one Python process handles API and background loops.

## D3. Postgres decides assignment, not Redis locks
Reason: row locks, conditional updates and unique indexes survive crashes and multiple instances. A Redis lock can expire while its holder is still working. Cost: more database round trips.

## D4. Reserve capacity when offering, not when accepting
Reason: otherwise a rider can hold more offers than free slots and accept all of them. Cost: a slot is idle for up to 30 s if the rider ignores the offer.

## D5. One pending offer per order, sequential
Reason: matches offering to the nearest rider, then the next. Cost: slower than broadcasting to several riders.

## D6. Redis stream plus a database sweeper
Reason: the stream satisfies queue-driven dispatch; the sweeper recovers anything lost. Cost: Redis polling every second, and Postgres queries only while READY orders are tracked in Redis.

## D7. Positions live only in Redis
Reason: very frequent, short-lived writes. Cost: no location history.

## D8. SSE, not WebSocket
Reason: one-way updates, plain HTTP, easy to test with curl. Cost: no client-to-server messages; needs `?token=` for browser EventSource.

## D9. Payment does not auto-accept
Reason: the state machine separates PLACED from ACCEPTED, and acceptance is gated on payment. Cost: a client must pay and then have the restaurant accept separately.

## D10. Replay handling
Stale timestamp: 400. Repeated event id: 200 with no effect, as providers retry. Cost: processed event ids stay in `webhook_events` with no cleanup.

## D11. Delay reason computed by code, LLM only words it
Reason: grounded and testable; works with no key. Cost: less flexible answers. The LLM only sees customer-scoped order facts and its answer is accepted only when it mentions the database status and no other status.

## D12. Straight-line ETA
Reason: no map service or key needed. Cost: ignores roads and traffic; uses configurable road factor and rider speed.

## D13. No batching or surge
Reason: route logic risks the concurrency area. Capacity 2 still works; orders are assigned one at a time.

## D14. Client sends item prices
Reason: no menu service in scope. Cost: not safe for real money. Listed as a known limit.

## D15. Redis fixed-window rate limit on login and support
Reason: cheap atomic INCR counter with TTL; key per route and actor per minute. Cost: fixed window allows a burst at the boundary; only login and support are limited.

## D16. Separate Redis pool for SSE and thread-offloaded Argon2
Reason: each SSE stream holds one pub/sub connection, so streams exhausted the shared pool and starved health checks and workers; each stream also held a route DB session open. Pub/sub uses its own pool and tracking closes its DB session before streaming. Argon2 hashing and verification run in worker threads so they do not block the event loop. Cost: one extra Redis pool and thread hops.

## D17. Database commit is authoritative over Redis side effects
Reason: failing a request after its database transaction committed left clients unsure about state the database had already changed. Post-commit status publishes and dispatch enqueues log failures; the READY flag and sweeper recover dispatch jobs, and clients can refetch. Cost: a notification may be missed until the next status update or snapshot.

## D18. Render-ready container and lazy DB checks
Reason: Render supplies `PORT`, a `postgresql://` `DATABASE_URL` with libpq SSL parameters, and a health check that should not depend on Postgres. The container binds `0.0.0.0:$PORT`, schema.sql runs at startup, `sslmode` maps to asyncpg `ssl`, `channel_binding` is dropped, `/` redirects to `/docs`, and `/healthz` checks only Redis. The sweeper tracks READY orders in Redis so an idle sweeper never polls Postgres. Cost: asyncpg cannot enforce `channel_binding=require`, and a startup/restart reconcile still reads Postgres once.
