# Tomato Dispatch

Backend for assigning food orders to riders, with live tracking.

Live: not deployed from this environment (no hosting credentials) · API docs: `/docs` when running locally

## Three-line description
Tomato Dispatch is a single FastAPI backend backed by PostgreSQL and Redis for food-order assignment.
It has idempotent orders, a signed payment webhook, queue-driven 30-second rider offers with capacity-safe row locks, SSE tracking with ETA, grounded support answers, delay reasons and rate limiting.
All 23 tests pass and the HTTP simulator reports zero double assignments and zero capacity violations; it was run locally against real PostgreSQL and Redis, not on a live HTTPS host.

## Run
```
cp .env.example .env
docker compose up --build
pytest -q
python scripts/simulate.py --base-url http://localhost:8000
```
Health check: `GET /healthz` returns 200 when Postgres and Redis are reachable.

`scripts/simulate.py` uses `POST /api/eval/actors` when `ENABLE_EVAL=true` (the docker-compose default) and falls back to `/api/auth/register` otherwise. It signs payment webhooks with `--webhook-secret`, `PAYMENT_WEBHOOK_SECRET`, or the compose default `dev-webhook-secret`. The test suite creates its own `tomato_test` database if missing; override with `TEST_DATABASE_URL` and `TEST_REDIS_URL` if needed.

## F14: race tests and simulator in one command
With the API running at `$BASE`, run both the 100-rider/300-order race test and the simulator:
```
python scripts/verify.py --base-url http://localhost:8000
```
Pass `--webhook-secret ...` if the API uses a non-default webhook secret.

## Tracking
`GET /api/orders/:id/track` (SSE). Auth by header or `?token=`.
```
curl -N -H "Authorization: Bearer $TOKEN" $BASE/api/orders/$ID/track
```
Events: `snapshot`, `status`, `location`, `eta`. Heartbeat every 15 s; closes after `DELIVERED` or `CANCELLED`.

## Rate limiting (bonus)
Login (per IP + email) and support (per customer) are limited to `RATE_LIMIT_PER_MIN` requests per minute (default 30). Past the limit the API returns 429 `RATE_LIMITED` with `Retry-After`. Show it with a curl loop:
```
for i in $(seq 1 31); do
  curl -s -o /dev/null -w "%{http_code}\n" -X POST $BASE/api/auth/login \
    -H 'Content-Type: application/json' \
    -d '{"email":"nobody@example.com","password":"wrong"}'
done
# first 30 lines: 401, last line: 429
```

## How double assignment is prevented
Order row lock, one pending offer per order (unique index), conditional capacity update with a CHECK, conditional accept using the database clock. See ARCHITECTURE.md.

## Assumptions
- Order body: `restaurant_id`, `items[{name, qty, price}]`, `delivery{lat,lng}`.
- Payment marks an order paid; the restaurant then accepts.
- A repeated webhook event id returns 200 and changes nothing.

## Test results
Run locally on 2026-12-26 against real PostgreSQL 17.9 and Redis 8.12.2:
```
$ pytest -q
23 passed in 46.44s

$ python scripts/verify.py --base-url http://127.0.0.1:8010 --webhook-secret sim-webhook-secret
== race tests ==
.                                                                        [100%]
1 passed in 20.66s
== simulator ==
actors: riders=15 restaurants=2 customers=5 capacity=2
orders: created=60 paid=60 ready=60 accepted=60 delivered=60
double_assignments=0
capacity_violations=0 max_observed_load=2 final_mismatches=0
http_errors=0 elapsed_s=26.0
RESULT: PASS
```

## Known limits
No refunds, menus, location history, road routing or batching. Item prices are client-supplied. No live HTTPS deployment yet: this environment has no hosting credentials or deploy tooling, so results above are from the local API with real Postgres and Redis.

## Docs
[BLUEPRINT](BLUEPRINT.md) · [ARCHITECTURE](ARCHITECTURE.md) · [DECISIONS](DECISIONS.md) · [AGENTS](AGENTS.md)
