# Notes

Bug log: symptom, cause, fix.

- Order create returned 500 "transaction is already begun": a SELECT before `async with session.begin()` autostarted SQLAlchemy's transaction; moved validation inside the single transaction block.
- Test server hung after 500s: unhandled traceback logging filled the unread subprocess stdout pipe; redirected test server output to `test-server.log`.
