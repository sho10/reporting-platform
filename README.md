# Reporting & Data Ingestion Platform

Self-hosted event analytics platform built with Node.js, Express, TypeScript, Kafka, ClickHouse, Redis and React.

## Quick start

Requires Docker with Compose v2. Run `docker compose up --build -d`, then open http://localhost:8080. API: http://localhost:3000. Inspect startup with `docker compose logs -f api worker`.

Send a sample event:

```sh
curl -X POST http://localhost:3000/api/events \
  -H 'Content-Type: application/json' -H 'x-api-key: local-dev-key' \
  -d "[{\"id\":\"550e8400-e29b-41d4-a716-446655440000\",\"accountId\":\"demo\",\"eventType\":\"item.updated\",\"duration\":250,\"status\":200,\"timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}]"
```

Wait for the worker and dashboard refresh. Run `k6 run benchmarks/load.js` with k6 installed to generate more events. The benchmark measures ingestion acknowledgement, not end-to-end persistence; no performance results are claimed.

## Architecture

```mermaid
flowchart LR
 Producer --> API[Express ingestion API] --> Kafka --> Worker[Node.js consumer] --> CH[ClickHouse]
 UI[React dashboard] --> Reports[Express reporting API] --> CH
 Reports --> Redis
```

The API validates batches of up to 1,000 events and returns 202 after Kafka acknowledges them. The consumer inserts batches into ClickHouse before resolving offsets. Reports query ClickHouse using parameterized filters, approximate p95 and ten-second Redis caching. Dashboard refreshes every 15 seconds. CSV exports are capped at 100,000 rows; text dimensions are prefixed with an apostrophe to mitigate spreadsheet formula injection.

## API

- POST `/api/events`: JSON array of events, ingestion API key required.
- GET `/api/reports?from=...&to=...&accountId=...&eventType=...&bucket=hour`: summary, time series and event breakdown. ISO timestamps required, maximum 31-day range. Bucket minute/hour/day.
- GET `/api/reports/export`: same filters, CSV.
- GET `/api/health`: process liveness only.

## Tests

`cd backend && npm install && npm test && npm run typecheck`.
Frontend: `cd frontend && npm install && npm run build`.

## Design limitations

Local development MVP, not production-ready. Single Kafka broker and ClickHouse instance. Kafka delivery is at least once; ReplacingMergeTree with FINAL deduplicates identical account/timestamp/id keys, not arbitrary duplicate IDs or conflicting payloads. Clients must retry with unchanged event IDs and timestamps. Invalid messages injected directly into Kafka can block the consumer; quarantine/DLQ is future work. Reports use query-time aggregation, not a separate stream-window engine. No report authentication or tenant isolation: account filters are not authorization. Keep services local; change default credentials before any shared deployment. TLS, quotas, authentication, monitoring, materialized rollups, integration tests and end-to-end load measurements are future work. Dependency lockfiles must be generated and audited before publishing. `docker compose down -v` deletes persisted data.
