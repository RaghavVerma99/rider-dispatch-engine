# AGENTS.md

Instructions for any coding agent working in this repo. Read `BLUEPRINT.md` (what), `ARCHITECTURE.md` (how) and `DECISIONS.md` (why) first.

## Project
Backend for food-delivery dispatch. One FastAPI app, PostgreSQL, Redis. No frontend.
Priority order: correctness of dispatch > exact API contract > tests > everything else.

## Stack
Python 3.12, FastAPI, Uvicorn, Pydantic v2, SQLAlchemy 2 async with asyncpg (plain SQL via `text()` for locking paths), redis-py asyncio, PyJWT, argon2-cffi, httpx, pytest + pytest-asyncio.

## Layout
```
app/
  main.py          app factory, lifespan (starts worker and sweeper), error handlers
  config.py        env settings
  db.py  redis.py  connections
  schema.sql       applied at startup, idempotent
  auth/  orders/  riders/  dispatch/  tracking/  payments/  support/  eval/
tests/             integration tests against real Postgres and Redis
scripts/simulate.py
docker-compose.yml  Dockerfile  .env.example  README.md
```
HTTP modules hold `routes.py` (HTTP only) and `service.py` (logic and SQL); `dispatch/` holds `service.py` and `queue.py`. `ratelimit.py` and `logging_filters.py` are shared helpers.

## Commands
```
docker compose up -d db redis
uvicorn app.main:app --reload
pytest -q
python scripts/simulate.py --base-url http://localhost:8000
```
Keep these true. If you change one, update this file and README.md.

## Invariants (never break these)
1. An order has at most one rider and at most one pending offer.
2. `0 <= riders.load <= riders.capacity`, always, enforced by a CHECK constraint.
3. Every status change is a conditional update on the expected current status.
4. A slot is reserved when an offer is created and released exactly once: on expiry, cancellation or delivery.
5. Dispatch never runs inside an HTTP request. Requests only enqueue.
6. Lock order: `orders` row, then `offers`, then `riders`.
7. Time comparisons for offer expiry use the database clock (`now()`), never app time.
8. The webhook signature is verified over the raw body before parsing.
9. The AI never writes data and never states a status that did not come from the database.

## Rules
- Do not rename routes, fields or headers listed in BLUEPRINT.md section 4.
- No check-then-write in application code where one SQL statement can do it.
- No Redis lock in place of a database constraint.
- Money is an integer. No floats.
- All errors use `{"error":{"code","message","details"}}`, including validation errors and 404 routes.
- Every order and offer route checks ownership, not just role.
- Never log tokens, signatures, secrets or `?token=` query values.
- No secrets in git. Add new settings to `.env.example` with empty values.
- No new dependency or service without an entry in DECISIONS.md.

## Workflow
- Build in the order in BLUEPRINT.md section 7. Finish and test a step before starting the next.
- One small commit per working step, with a message saying what now works. Never squash or rewrite history.
- Write the race test together with the dispatch code, not after it.
- Do not report something as working unless you ran it. Say what you did not run.
- After each step, explain the transaction or algorithm in plain words to the human, who must defend it in a walkthrough.
- When a bug is found, add one line to `NOTES.md`: symptom, cause, fix.

## Definition of done for a step
Code runs, its tests pass, the route shows correctly in `/docs`, docs updated, committed.
