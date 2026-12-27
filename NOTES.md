# Notes

Bug log: symptom, cause, fix.

- Order create returned 500 "transaction is already begun": a SELECT before `async with session.begin()` autostarted SQLAlchemy's transaction; moved validation inside the single transaction block.
- Test server hung after 500s: unhandled traceback logging filled the unread subprocess stdout pipe; redirected test server output to `test-server.log`.
- Accept returned 500 "transaction is already begun": the ownership lookup SELECT ran before `session.begin()`; moved it inside the transaction before locking the order row.
- Dispatch candidate capacity query failed binding `ANY(CAST(:ids AS uuid[]))` with a string: switched to SQLAlchemy expanding `IN :ids` with UUID objects.
- Fresh Docker-style Postgres failed tests because conftest assumed a pre-existing passwordless `tomato_test`; conftest now defaults to compose credentials and auto-creates the test database from `TEST_DATABASE_URL`.
- 100 concurrent SSE streams made `/healthz` return 503/Redis `MaxConnectionsError` and one stream fail: each stream held a DB session checkout for its lifetime and one pubsub connection from the shared 100-connection Redis pool; closed the DB session before streaming and moved pubsub streams to a separate 200-connection pool.
- Login/register froze the event loop for about 100 ms per Argon2 hash/verify: Argon2 ran synchronously in an async request; moved hash and verify calls to `asyncio.to_thread`.
- During a Redis restart, status/accept/payment requests returned 500 after their database transaction had committed: post-commit Redis publish or dispatch XADD errors propagated; caught and logged them, leaving the READY flag and sweeper to recover dispatch.
- Simulator loops exited permanently on the first transport error or 5xx during injected restarts, leaving unfinished orders: added bounded retry for transient errors and status reconciliation after a lost response; 5xx responses remain counted in the output.
- Production accepted JWTs signed with the public development key: added startup validation requiring a non-default JWT secret of at least 32 bytes in production and a regression test for both rejection and acceptance.
- Render health previously failed because its Redis URL was missing: configured the same-region Key Value URL and added a regression check that reports 503 when Redis is unreachable.
- Tracking returned empty HTTP 200 streams when the initial Redis subscription failed: moved subscription and snapshot preparation before response headers and return a standard 503 on Redis failure.
