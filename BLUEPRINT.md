# Blueprint: Tomato Dispatch

## 1. Definite outcome
By submission there is:
1. A live HTTPS API with OpenAPI at `/docs`, kept up until 31 Jan 2027.
2. A public repo created after the brief unlocked, with incremental commits.
3. A passing test run for dispatch races, idempotency, state machine and webhook.
4. A simulator run against the live URL with zero double assignments and no rider over capacity.
5. A 3-line description that claims only what runs.

Success is measured by: every mandatory feature below passing its acceptance check.

## 2. Non-goals
Frontend, real payments, menus and catalog, maps or road routing, push notifications, microservices, Kafka, Kubernetes, order batching, surge pricing.

## 3. Features and acceptance checks

| ID | Feature | Done when |
| --- | --- | --- |
| F1 | Register and login for customer, restaurant, rider; admin seeded from env; JWT | Wrong role gets 403, bad token 401 |
| F2 | Input validation and one error shape | A bad body returns 422 in the standard shape |
| F3 | Idempotent order creation | 20 parallel calls with one key create 1 order |
| F4 | State machine | Every illegal transition returns 409 |
| F5 | Location ingestion in Redis GEO | Ping returns quickly without a Postgres write |
| F6 | Offline detection | Rider silent over 60 s is never offered an order |
| F7 | Queue-driven dispatch, 30 s offers, fallback to next rider | Ignored offer moves on |
| F8 | Concurrency safety | 100 riders, 300 orders: no double assignment, load within capacity |
| F9 | SSE tracking with ETA | Status and location events arrive; ETA changes as rider moves |
| F10 | Signed idempotent payment webhook | Forged and stale rejected; repeat has no effect |
| F11 | Grounded support answers | Answer's status equals the database status, with or without an LLM |
| F12 | Delay classification for ops | Admin sees a reason per open order |
| F13 | Eval hooks | Exact shapes, behind `ENABLE_EVAL` |
| F14 | Race tests and simulator | Both run from one command |
| F15 (bonus) | Rate limiting | 429 past the limit; simulator never hits it |
| F16 (bonus) | Surge-aware dispatch: when waiting orders exceed free slots, serve oldest first and widen radius to 8 km | Test shows oldest order offered first; `GET /api/admin/surge` reports the state |
| F17 | CI running tests on every push | Green run visible on GitHub |
| F18 | Support uses real LLM tool calls on the live app and returns `tools_used` | Live answer lists the tools it called |

## 4. API contract

Auth is `Authorization: Bearer <jwt>` unless stated.

| Method and path | Role | Request | Success |
| --- | --- | --- | --- |
| POST /api/auth/register | public | `{email, password, role, lat?, lng?, capacity?}` (role: customer, restaurant, rider) | 201 `{id, token}` |
| POST /api/auth/login | public | `{email, password}` | 200 `{id, token}` |
| POST /api/orders | customer | header `Idempotency-Key`; body below | 201 Order |
| POST /api/orders/:id/status | per transition | `{status}` | 200 Order |
| GET /api/orders/:id | its customer, restaurant, rider, admin | | 200 Order |
| GET /api/orders/:id/track | its customer, admin | header or `?token=` | SSE stream |
| POST /api/riders/:id/location | that rider | `{lat, lng}` | 204 |
| GET /api/riders/:id/offers | that rider | | `{"offers":[{"offer_id","order_id"}]}` |
| POST /api/riders/:id/offers/:offerId/accept | that rider | empty | 200 `{offer_id, order_id, status}` |
| POST /api/payments/webhook | signature | see below | 200 |
| POST /api/support/ask | customer | `{question, order_id?}` | `{answer, facts, delay_reason}` |
| GET /api/admin/surge | admin | | `{waiting, free_slots, surge}` |
| GET /api/admin/delays | admin | | `{delays:[{order_id, status, reason, minutes}]}` |
| POST /api/eval/actors | public, env flag | see below | actors with tokens |
| GET /healthz | public | | 200 |

**Order request (ASSUMED, verify against the brief):**
```json
{"restaurant_id":"...","items":[{"name":"Biryani","qty":1,"price":25000}],"delivery":{"lat":28.47,"lng":77.50}}
```
Total is computed by the server as the sum of `qty * price`.

**Order response:**
```json
{"id":"...","status":"PLACED","total":25000,"payment_status":"PENDING","customer_id":"...","restaurant_id":"...","rider_id":null,"items":[],"delivery":{"lat":28.47,"lng":77.50},"created_at":"..."}
```

**Eval actors (exact):**
```json
{"riders":3,"restaurants":1,"customers":1,"near":{"lat":28.47,"lng":77.50},"rider_capacity":2}
```
returns
```json
{"riders":[{"id":"","token":"","capacity":2}],"restaurants":[{"id":"","token":""}],"customers":[{"id":"","token":""}]}
```
Restaurants are placed at `near`. Riders appear for dispatch once they ping.

**Webhook (exact):** header `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, body
```json
{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"...","amount":25000}}
```

**Errors**

| HTTP | Codes |
| --- | --- |
| 400 | STALE_SIGNATURE |
| 401 | UNAUTHENTICATED, BAD_SIGNATURE |
| 403 | FORBIDDEN |
| 404 | NOT_FOUND |
| 409 | ILLEGAL_TRANSITION, PAYMENT_REQUIRED, OFFER_EXPIRED, EMAIL_TAKEN |
| 422 | VALIDATION_ERROR, IDEMPOTENCY_KEY_REUSED, AMOUNT_MISMATCH |
| 429 | RATE_LIMITED |

## 5. Business rules
- Payment marks an order paid. The restaurant still accepts it. Accepting an unpaid order returns 409 PAYMENT_REQUIRED.
- Customer cancels from PLACED or ACCEPTED. Restaurant and admin cancel before PICKED_UP.
- Dispatch starts at READY. Radius 5 km (configurable). Offer lasts 30 s.
- With no eligible rider the order stays READY and is retried every 3 s.
- A paid order that is cancelled is not refunded (out of scope, listed in README).

## 6. Delay reasons (first match wins)

| Reason | Rule |
| --- | --- |
| PAYMENT_PENDING | PLACED and unpaid |
| RESTAURANT_SLOW | PLACED (paid) over 3 min, or ACCEPTED past prep time (default 15 min) |
| OFFERS_TIMING_OUT | READY, no rider, 2 or more expired offers |
| NO_RIDER_AVAILABLE | READY, no rider, over 60 s |
| IN_TRANSIT_SLOW | Assigned or picked up, over 30 min since ready |
| ON_TIME | otherwise |

## 7. Build order (tonight, IST)

| Step | By | Work |
| --- | --- | --- |
| 0 | 21:45 | Verify deadline and brief; repo; hello-world deployed with Postgres and Redis |
| 1 | 22:00 | Schema, errors, auth, eval actors |
| 2 | 22:15 | Orders, idempotency, state machine, webhook |
| 3 | 22:45 | Locations, worker, offers, accept, expiry, race test |
| 4 | 23:05 | SSE, ETA, support endpoint, admin delays |
| 5 | 23:20 | Simulator against live, README filled with real results |
| 6 | 23:30 | Submit |

F15 is built right after step 3: the brief awards +30 for any bonus feature working live. Limit login and support (429 with Retry-After), and document a curl loop that shows it.

Cut order if late: simulator polish, LLM wording (keep the template), extra tests, F12.
If step 3 is not finished by 23:00, stop adding features and make it correct.
