# OFM Migration Bridge

Kafka migration/recovery relay, not business service.

## Ownership and flow

Kafka consume → validate/translate → target topic or DLQ; Prometheus worker metrics.

## Technologies and libraries

Go, `segmentio/kafka-go`, pgx for configured relay, and Prometheus client_golang.

| Library | Role |
|---|---|
| `pgx/v5` | PostgreSQL access for the optional failure relay. |
| Go `log` package (current implementation) | Startup/worker log output; this executable does not yet use shared zap logging. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `prometheus/client_golang` | Bridge health and processing counters exposed to Prometheus. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `MIGRATION_DEAD_LETTER_TOPIC` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_EVENT_PREFIX` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_FAILURE_DATABASE_URL` | Optional; unset unless needed | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_KAFKA_BROKERS` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_KAFKA_CONSUMER_GROUP` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_KAFKA_SOURCE_TOPICS` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_KAFKA_START_OFFSET` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_METRICS_ADDRESS` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_RELAY_FAILURES` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_REPLAY_DLQ` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_REPLAY_LIMIT` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |
| `MIGRATION_SCHEMA_REGISTRY_URL` | Optional; default is configured in code | Migration routing, recovery, audit, or relay configuration. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

The bridge exposes Prometheus worker metrics. Its executable currently uses the standard Go logger rather than shared Uber zap, and does not wire an OpenTelemetry trace exporter; dependency presence alone is not active tracing. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` runs focused standard-library unit tests for bridge behavior/configuration; no Ginkgo, GoMock, or Testcontainers dependency is declared.

## Development

```sh
go run ./cmd/migration-bridge
go test ./...
```

Configure Kafka and any enabled database relay before running; deployment is managed by ofm-infra.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
