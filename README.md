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
 Worker -->|Invalid records| DLQ[Kafka dead-letter topic]
 UI[React dashboard] --> Reports[Express reporting API] --> CH
 Reports --> Redis
```

The API validates batches of up to 1,000 events and returns 202 after Kafka acknowledges them. The consumer inserts batches into ClickHouse before resolving offsets. Reports query ClickHouse using parameterized filters, approximate p95 and ten-second Redis caching. Dashboard refreshes every 15 seconds. CSV exports are capped at 100,000 rows; text dimensions are prefixed with an apostrophe to mitigate spreadsheet formula injection.

## Kafka dead letters

The API and worker use KafkaJS admin calls at startup to create missing topics on the same broker. Both `reporting.events.v1` and `reporting.events.v1.dlq` use three partitions and replication factor one. Existing topics and volumes are left intact. HTTP batch validation still rejects invalid requests before Kafka.

The worker checks raw Kafka values for empty input, strict UTF-8, JSON and the shared event schema. Each permanent failure produces one JSON record keyed by `topic:partition:offset` with these fields.

- `id` matches the Kafka key. `topic`, `partition`, `offset` and `timestamp` describe the source. Offset and Kafka timestamp (milliseconds) remain strings.
- `keyBase64` and `payloadBase64` preserve the original bytes. Null stays null and empty bytes become an empty string. Treat the DLQ as sensitive event data. Base64 provides no confidentiality.
- `category` is `empty_value`, `malformed_json` (including invalid UTF-8) or `invalid_event`. `details` holds bounded error codes and schema paths. `failedAt` is a UTC ISO timestamp.

The DLQ topic sets `max.message.bytes` to 2 MiB for Base64 expansion of ordinary source records (Kafka's default batch limit is about 1 MiB). The worker publishes one record per send and accepts up to 1,500,000 combined key and payload bytes for quarantine. Larger invalid records, including unusually compressible inputs, stop progress without truncation or committing the chunk. Check topic limits and worker logs before restarting. Existing topic settings are not rewritten.

For each partition the worker processes up to 1,000 records at a time. It waits for all in-sync replicas to acknowledge each dead letter and for ClickHouse to accept all valid rows before resolving any offsets in the chunk. KafkaJS handles commits and heartbeats. Broker, publication and ClickHouse failures propagate for retry or worker restart with the chunk uncommitted. A crash or rebalance before commit can repeat writes to either destination. Delivery is **at least once**. The stable DLQ key supports future deduplication but duplicate records remain visible and failure times may differ. There is no replay or inspection API.

## API

- POST `/api/events`: JSON array of events, ingestion API key required.
- GET `/api/reports?from=...&to=...&accountId=...&eventType=...&bucket=hour`: summary, time series and event breakdown. ISO timestamps required, maximum 31-day range. Bucket minute/hour/day.
- GET `/api/reports/export`: same filters, CSV.
- GET `/api/health`: process liveness only.

## Tests

`cd backend && npm install && npm test && npm run typecheck`.
Frontend: `cd frontend && npm install && npm run build`.

### Isolated Kafka and ClickHouse integration test

Run from the project root with Docker Compose v2. Use a fresh project name for each run. The test requires empty Kafka topics and writes synthetic data only. No host ports are published. The final command removes only this temporary project's containers and volumes.

```sh
project="dlqtest-$(date +%s)-$$"
docker compose -p "$project" -f compose.yaml build worker
docker compose -p "$project" -f compose.yaml up -d --wait kafka clickhouse
docker compose -p "$project" -f compose.yaml run --rm --no-deps worker node --import tsx --test test/dlq.integration.ts
docker compose -p "$project" -f compose.yaml down -v
```

## Design limitations

Local development MVP, not production-ready. Single Kafka broker and ClickHouse instance. Kafka delivery is at least once; ReplacingMergeTree with FINAL deduplicates identical account/timestamp/id keys, not arbitrary duplicate IDs or conflicting payloads. Clients must retry with unchanged event IDs and timestamps. Reports use query-time aggregation, not a separate stream-window engine. No report authentication or tenant isolation: account filters are not authorization. Keep services local; change default credentials before any shared deployment. TLS, quotas, authentication, monitoring, materialized rollups and end-to-end load measurements are future work. Dependency lockfiles must be generated and audited before publishing. `docker compose down -v` deletes persisted data.
