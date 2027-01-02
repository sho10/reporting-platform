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
 Worker -->|Retry state| Redis
 Worker -->|Invalid or exhausted records| DLQ[Kafka dead-letter topic]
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

### Processing retries

Permanent validation failures go directly to the DLQ without using the retry budget. Only ClickHouse insertion failures consume attempts, including connection failures and ambiguous timeouts. Kafka, DLQ and retry-store failures interrupt processing and leave unfinished chunks available for recovery.

Set these worker environment variables in Compose or directly in the worker process. Invalid values fail worker startup.

| Variable                      | Default | Accepted values                          |
| ----------------------------- | ------: | ---------------------------------------- |
| `PROCESSING_MAX_ATTEMPTS`     |       4 | 1–100 including the initial insert       |
| `PROCESSING_INITIAL_DELAY_MS` |    1000 | Positive integer up to the maximum delay |
| `PROCESSING_MAX_DELAY_MS`     |   30000 | Positive integer up to 2147483647        |

After failure number _n_, the delay ceiling is the smaller of the maximum and `initial × 2^(n−1)`. Bounded jitter selects 80–100% of that ceiling, rounded up to milliseconds. The default three retries wait 0.8–1, 1.6–2 and 3.2–4 seconds. The worker stores the next eligible time so downtime counts toward the delay. It checks heartbeats and batch validity at least every 500 ms during backoff. Shutdown interrupts the asynchronous timer.

The worker processes up to 1,000 source records per partition chunk. Fresh valid rows normally share one ClickHouse insert. A failed batch counts once for each included row. The worker then retries those rows individually in source order so one bad row can exhaust its budget while its neighbors succeed. A limit of one disables this isolation because there is no retry budget. In-place retries delay later messages in the partition. A prolonged outage can cause many individual inserts and send otherwise valid events to the DLQ. The single consumer can also delay other partitions. Validation failures are still published during classification, so the two destinations have no shared output order.

Exhausted events use the same DLQ envelope and size checks with `category` set to `retry_exhausted`, `details` set to `["clickhouse_insert_failed"]`, the recorded `attempts` count and UTC ISO `firstFailedAt` and `lastFailedAt` timestamps. Validation records retain their original format. No raw database error is included.

### State, commits and recovery

The worker reads Redis keys named `processing-retry:<topic>:<partition>:<offset>` separately from `report:` cache entries. A Lua compare-and-set records the failed attempt count, first and last failure times and `nextAttemptAt` (Unix milliseconds) atomically for the failed group. Worker restarts resume recorded failures. Exhausted records go straight back to publication if still uncommitted. Redis read or update failures stop the chunk. Compose restarts the worker when KafkaJS cannot recover internally.

Automatic commits are disabled. Only after every message has a successful insert or a DLQ acknowledgement from all in-sync replicas does the worker resolve the chunk and explicitly commit its next Kafka offset. Retry keys have no TTL and are deleted only after that commit succeeds. A failed publication or uncertain commit retains the budget. A crash or Redis failure after commit can leave unused keys behind. Reusing topic names and offsets after deleting a topic can encounter stale state.

Delivery is **at least once**. A crash after a database failure but before Redis records it can allow an extra attempt. An insert may succeed before a timeout or crash, so an event can appear in both ClickHouse and the DLQ. Repeated inserts rely on the existing ReplacingMergeTree key and `FINAL`. Repeated DLQ writes share a deterministic ID but remain visible as duplicates. There is no automatic replay or inspection API.

Compose uses the existing Redis service with its image defaults, no configured named Redis volume and no explicit append-only logging. Worker restarts retain counts while Redis retains its data. Redis data loss, eviction or container replacement can reset counts. Durable recovery across Redis loss would require separately planned persistence and backup settings.

## API

- POST `/api/events`: JSON array of events, ingestion API key required.
- GET `/api/reports?from=...&to=...&accountId=...&eventType=...&bucket=hour`: summary, time series and event breakdown. ISO timestamps required, maximum 31-day range. Bucket minute/hour/day.
- GET `/api/reports/export`: same filters, CSV.
- GET `/api/health`: process liveness only.

## Tests

`cd backend && npm install && npm test && npm run typecheck`.
Frontend: `cd frontend && npm install && npm run build`.

### Isolated Kafka, ClickHouse and Redis integration test

Run from the project root with Docker Compose v2. Use a fresh project name for each run. The test requires empty Kafka topics and writes synthetic data only. It also interrupts a worker during backoff using a closed ClickHouse port, restarts it and checks the stored budget, DLQ record and post-commit cleanup. No host ports are published. The final command removes only this temporary project's containers and volumes.

```sh
project="dlqtest-$(date +%s)-$$"
docker compose -p "$project" -f compose.yaml build worker
docker compose -p "$project" -f compose.yaml up -d --wait kafka clickhouse redis
docker compose -p "$project" -f compose.yaml run --rm --no-deps worker node --import tsx --test test/dlq.integration.ts
docker compose -p "$project" -f compose.yaml down -v
```

## Design limitations

Local development MVP, not production-ready. Single Kafka broker and ClickHouse instance. Kafka delivery is at least once; ReplacingMergeTree with FINAL deduplicates identical account/timestamp/id keys, not arbitrary duplicate IDs or conflicting payloads. Clients must retry with unchanged event IDs and timestamps. Reports use query-time aggregation, not a separate stream-window engine. No report authentication or tenant isolation: account filters are not authorization. Keep services local; change default credentials before any shared deployment. TLS, quotas, authentication, monitoring, materialized rollups and end-to-end load measurements are future work. Dependency lockfiles must be generated and audited before publishing. `docker compose down -v` deletes persisted data.
