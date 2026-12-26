# Tomato Dispatch

Backend for assigning food orders to riders, with live tracking.

Live: TODO · API docs: TODO/docs

## Run
```
cp .env.example .env
docker compose up --build
pytest -q
python scripts/simulate.py --base-url http://localhost:8000
```
Health check: `GET /healthz` returns 200 when Postgres and Redis are reachable.

## Tracking
`GET /api/orders/:id/track` (SSE). Auth by header or `?token=`.
```
curl -N -H "Authorization: Bearer $TOKEN" $BASE/api/orders/$ID/track
```
Events: `snapshot`, `status`, `location`, `eta`.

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
TODO: paste real output only.

## Known limits
No refunds, menus, location history, road routing or batching. Item prices are client-supplied.

## Docs
[BLUEPRINT](BLUEPRINT.md) · [ARCHITECTURE](ARCHITECTURE.md) · [DECISIONS](DECISIONS.md) · [AGENTS](AGENTS.md)
