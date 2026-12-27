# Tomato Dispatch

## What this does

I built a FastAPI backend that takes food orders, dispatches them to riders, and streams tracking updates over SSE. It stores orders, offers and locks in PostgreSQL, keeps rider positions and dispatch jobs in Redis, and verifies signed payment webhooks over the raw request body.

## Live link

Live API: https://rider-dispatch-engine.onrender.com. OpenAPI docs are at [https://rider-dispatch-engine.onrender.com/docs](https://rider-dispatch-engine.onrender.com/docs), and `/` redirects there. The Render service requires reachable `DATABASE_URL` and `REDIS_URL` values and a high-entropy `JWT_SECRET` of at least 32 bytes. Startup refuses the documented development JWT secret in a Render or production runtime. Set a separate `PAYMENT_WEBHOOK_SECRET` before enabling real payment-provider traffic.

The Dockerfile is ready for Render: it listens on `0.0.0.0:$PORT`, and `DATABASE_URL` accepts a `postgresql://` URL, converts it for asyncpg, maps `sslmode` to asyncpg's `ssl` setting and drops `channel_binding`, which asyncpg does not support. The app applies `app/schema.sql` at startup. `/healthz` checks only Redis, not Postgres, and the sweeper only queries Postgres while READY orders are tracked in Redis, so an idle sweeper does not poll the database.

I ran this on Windows Git Bash with Python 3.14.11, PostgreSQL 17.9 and Redis 8.12.2. Local PostgreSQL needs a `tomato` database for the default `DATABASE_URL`, with user and password `postgres`/`postgres`. Start the API in one terminal:

```bash
. .venv/Scripts/activate
export PAYMENT_WEBHOOK_SECRET=dev-webhook-secret
python -m uvicorn app.main:app --port 8000
```

## One curl walkthrough from order to delivery

Run this bash block in a second terminal while the API is running. It registers a customer, restaurant and rider, places and pays for an order, accepts the rider offer, picks up and delivers it, then prints the order with `"status":"DELIVERED"`. Python is only used to read JSON fields, and OpenSSL signs the webhook.

```bash
set -euo pipefail
BASE=http://localhost:8000
n=$(date +%s%N)
field() { python -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"; }

CUSTOMER=$(curl -s -X POST "$BASE/api/auth/register" -H 'Content-Type: application/json' -d "{\"email\":\"c$n@example.com\",\"password\":\"password123\",\"role\":\"customer\"}")
RESTAURANT=$(curl -s -X POST "$BASE/api/auth/register" -H 'Content-Type: application/json' -d "{\"email\":\"r$n@example.com\",\"password\":\"password123\",\"role\":\"restaurant\",\"lat\":28.47,\"lng\":77.50}")
RIDER=$(curl -s -X POST "$BASE/api/auth/register" -H 'Content-Type: application/json' -d "{\"email\":\"d$n@example.com\",\"password\":\"password123\",\"role\":\"rider\",\"lat\":28.47,\"lng\":77.50,\"capacity\":2}")
CT=$(field token <<<"$CUSTOMER"); RT=$(field token <<<"$RESTAURANT"); RID=$(field id <<<"$RESTAURANT"); DID=$(field id <<<"$RIDER"); DT=$(field token <<<"$RIDER")

ORDER=$(curl -s -X POST "$BASE/api/orders" -H "Authorization: Bearer $CT" -H "Idempotency-Key: walk-$n" -H 'Content-Type: application/json' -d "{\"restaurant_id\":\"$RID\",\"items\":[{\"name\":\"Biryani\",\"qty\":1,\"price\":25000}],\"delivery\":{\"lat\":28.47,\"lng\":77.50}}")
OID=$(field id <<<"$ORDER"); TOTAL=$(field total <<<"$ORDER")

RAW="{\"id\":\"evt-$n\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$OID\",\"amount\":$TOTAL}}"
T=$(date +%s)
SIG=$(printf '%s' "$T.$RAW" | openssl dgst -sha256 -hmac dev-webhook-secret -hex | awk '{print $2}')
curl -s -X POST "$BASE/api/payments/webhook" -H 'Content-Type: application/json' -H "X-Signature: t=$T,v1=$SIG" --data-binary "$RAW"; echo

for status in ACCEPTED READY; do
  curl -s -X POST "$BASE/api/orders/$OID/status" -H "Authorization: Bearer $RT" -H 'Content-Type: application/json' -d "{\"status\":\"$status\"}"; echo
done

curl -s -o /dev/null -w 'ping %{http_code}\n' -X POST "$BASE/api/riders/$DID/location" -H "Authorization: Bearer $DT" -H 'Content-Type: application/json' -d '{"lat":28.47,"lng":77.50}'
for i in $(seq 1 20); do
  OFFERS=$(curl -s "$BASE/api/riders/$DID/offers" -H "Authorization: Bearer $DT")
  OFFER_ID=$(python -c 'import json,sys; o=json.load(sys.stdin)["offers"]; print(o[0]["offer_id"] if o else "")' <<<"$OFFERS")
  [ -n "$OFFER_ID" ] && break
  sleep 0.5
done
curl -s -X POST "$BASE/api/riders/$DID/offers/$OFFER_ID/accept" -H "Authorization: Bearer $DT"; echo

for status in PICKED_UP DELIVERED; do
  curl -s -X POST "$BASE/api/orders/$OID/status" -H "Authorization: Bearer $DT" -H 'Content-Type: application/json' -d "{\"status\":\"$status\"}"; echo
done
curl -s "$BASE/api/orders/$OID" -H "Authorization: Bearer $CT"; echo
```

## How double assignment is prevented

I use PostgreSQL locks and constraints, not Redis locks. The dispatch worker locks the order row with `FOR UPDATE`, checks that the order is still READY with no rider and no pending offer, then reserves one slot with `UPDATE riders SET load = load + 1 WHERE actor_id = :id AND load < capacity RETURNING actor_id` and inserts the offer in the same transaction. Partial unique indexes allow one pending offer and one accepted offer per order, and a CHECK keeps `0 <= load <= capacity`. Accept locks the order and then the offer, uses the database clock in `expires_at > now()`, and sets `rider_id` only when it is still null and the order is READY. Expiry, cancellation and delivery each release one slot once. The full flow and race table are in [ARCHITECTURE.md](ARCHITECTURE.md) and [RACES.md](RACES.md).

## What I tested with real numbers

I ran `python -m pytest -q` from the active venv and got 48 passed, 1 warning in 94.85s. The warning is PyJWT's key-length warning for the 24-byte test secret in `tests/conftest.py`. The tests cover auth, error shapes, order fields, idempotency, every state transition, raw-body webhook signatures, offers and expiry, capacity races, SSE events, support grounding, admin delays and rate limits.

Using the Docker command's `0.0.0.0:$PORT` shell line on port 8123 with `DATABASE_URL=postgresql://...?...&sslmode=disable&channel_binding=require`, `/healthz` returned 200, `/` redirected to `/docs`, and startup created the schema tables. I ran `python scripts/simulate.py --base-url http://localhost:8123 --webhook-secret dev-webhook-secret` against that server. It delivered 300 of 300 orders with 0 double assignments, 0 capacity violations, max rider load 2, 0 HTTP errors, 0 HTTP 5xx, 0 HTTP 429, p50 accept latency 933.0 ms, p95 accept latency 3679.8 ms, in 224.4s, and printed `RESULT: PASS`. The run ignored and expired 80 offers. I also restarted Redis at 40 s and the API at 85 s during an earlier local 300-order run; all 300 orders delivered with 0 stuck orders, 0 load mismatches and 0 riders holding two slots for one order, with one Redis-down location ping returning 500 and being retried. The Redis shutdown test is in `tests/test_resilience.py`.

## What is missing

The live service is on Render's free plan and may sleep when idle. The repo ships development defaults for webhook, admin and Postgres credentials; override them before hosting. No LLM key is set locally, so support uses its template, and the LLM wording path is tested only against a local fake server. There is no frontend, no refunds, no menus, no location history, no road routing and no batching. Docker is not installed on this machine, so I ran the container command directly rather than building the image.
