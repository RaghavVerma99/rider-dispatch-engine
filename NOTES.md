# Notes

Bug log: symptom, cause, fix.

- Order create returned 500 "transaction is already begun": a SELECT before `async with session.begin()` autostarted SQLAlchemy's transaction; moved validation inside the single transaction block.
- Test server hung after 500s: unhandled traceback logging filled the unread subprocess stdout pipe; redirected test server output to `test-server.log`.
- Accept returned 500 "transaction is already begun": the ownership lookup SELECT ran before `session.begin()`; moved it inside the transaction before locking the order row.
- Dispatch candidate capacity query failed binding `ANY(CAST(:ids AS uuid[]))` with a string: switched to SQLAlchemy expanding `IN :ids` with UUID objects.
