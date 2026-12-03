# Workflow engine

A TypeScript HTTP gateway stores each workflow and its initial audit event in one SQLite transaction. A scheduler dispatches the current stage to a simulated legacy receiver and then sends a signed webhook.

Use Node.js 24+ and Python 3.12.

```sh
npm ci
npm run check
npm run build
python -m unittest -v test_recovery test_concurrency
```

For an interactive loopback demo, set distinct `BRIDGE_WRITER_TOKEN`, `BRIDGE_READER_TOKEN` and `BRIDGE_WEBHOOK_SECRET` values of at least 24 characters. Run `docker compose up --build` and open http://127.0.0.1:8090. Submit `{"reference":"demo"}` to `POST /v1/workflows` with the writer token and a stable `Idempotency-Key`. See the [API contract](openapi.v1.yml).

## Dispatch and recovery

Run one gateway per database. `BRIDGE_WORKERS` accepts 1–16 and defaults to one. Within that process the scheduler claims distinct due workflow IDs in memory, so slots can overlap external I/O. The durable SQLite stage stays pending until its result and audit transition commit. A restart can therefore re-drive a stage after an ambiguous response. Dispatch can occur more than once; downstream idempotency determines whether the business effect repeats. The simulated receiver deduplicates by stage and ID.

Independent workflows can finish out of order. In-flight calls can finish after a shared circuit opens. The tests cover concurrency, duplicate submissions, timeout, process restart and replay. Set `BRIDGE_CHROME` to a Chromium executable for the optional dashboard check. Full OpenAPI conformance, Compose execution and hosted deployment remain unverified.

In a matched loopback comparison with a 35 ms simulated delay per stage, 48 workflows took a median 4.49 s on the original one-slot scheduler and 1.64 s on the four-slot scheduler, across three trials each. That measures local completion under an I/O-bound synthetic workload.
