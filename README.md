# Workflow engine

A TypeScript HTTP gateway stores each accepted workflow and its audit entry in one SQLite transaction. The workflow row is also the durable dispatch record. A scheduler sends the current stage to a simulated legacy receiver, then sends a signed webhook. Retries keep the workflow ID stable, and the simulated receiver deduplicates by stage and ID.

Use Node.js 24 or later and Python 3.12.

```sh
npm ci
npm run check
npm run build
python -m unittest -v test_recovery
```

The tests start both services on loopback and exercise outage, timeout, restart, replay and duplicate delivery. Set `BRIDGE_CHROME` to an installed Chromium executable to include the dashboard check.

For interactive use, set distinct `BRIDGE_WRITER_TOKEN`, `BRIDGE_READER_TOKEN` and `BRIDGE_WEBHOOK_SECRET` values of at least 24 characters. Run `docker compose up --build` and open http://127.0.0.1:8090. Submit `{"reference":"demo"}` to `POST /v1/workflows` with the writer bearer token and a stable `Idempotency-Key` header. See [the API contract](openapi.v1.yml) for replay.

A single scheduler owns the database and dispatches one call at a time. Remote delivery is at least once after an ambiguous crash. The receiver is a local simulation. Full OpenAPI conformance, container execution and hosted deployment remain unverified.