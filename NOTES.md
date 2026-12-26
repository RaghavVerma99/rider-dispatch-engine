# Notes

Bug log: symptom, cause, fix.

- Order create returned 500 "transaction is already begun": a SELECT before `async with session.begin()` autostarted SQLAlchemy's transaction; moved validation inside the single transaction block.
- Test server hung after 500s: unhandled traceback logging filled the unread subprocess stdout pipe; redirected test server output to `test-server.log`.
- Accept returned 500 "transaction is already begun": the ownership lookup SELECT ran before `session.begin()`; moved it inside the transaction before locking the order row.
- Dispatch candidate capacity query failed binding `ANY(CAST(:ids AS uuid[]))` with a string: switched to SQLAlchemy expanding `IN :ids` with UUID objects.
- Fresh Docker-style Postgres failed tests because conftest assumed a pre-existing passwordless `tomato_test`; conftest now defaults to compose credentials and auto-creates the test database from `TEST_DATABASE_URL`.
- `GET /healthz` returned a bare `{"status":"unhealthy"}` 503 instead of the standard error envelope; now returns `{"error":{"code":"SERVICE_UNAVAILABLE",...}}` with 503.
