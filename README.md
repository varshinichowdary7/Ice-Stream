# IceStream — Real-Time Lakehouse Observability

> Catch bad data the moment it enters the pipeline — not when a dashboard breaks
> in a board meeting.

IceStream is Project 2 of the Axlero *Advanced Data Analytics* track. It is a
**self-healing streaming data pipeline**: e-commerce checkout telemetry flows
through Kafka, a real-time observability service runs data-quality rules on every
record, and — the moment quality drops — a **circuit breaker** quarantines the bad
data to a Dead-Letter Queue instead of letting it corrupt the lakehouse. A live
**React Flow** dashboard shows exactly which pipeline stage is healthy, degraded,
or quarantined, with an incident log of every pause and resume.

## Why this design

Traditional batch ETL catches bad data hours later, downstream, after it has
already poisoned reports. IceStream treats **data quality as a real-time
engineering concern**: every record is validated in-flight, the lakehouse only
ever receives data that passed the rules, and the exact moment and reason a
pipeline was paused is captured — zero human intervention required.

## Architecture

```
  Event generator ─▶ Kafka: checkout.events.raw
  (mock checkouts,       │
   injected anomalies)    ▼
                     Observability service            (observability/)
                     ├─ rules engine (GE-style expectations)
                     ├─ circuit breaker (error rate > 2% ⇒ trip)
                     ├─ pipeline state + incident log
                     │        ├─ clean ─▶ Kafka: checkout.events.clean ─▶ Flink ─▶ Iceberg  checkout.events
                     │        └─ bad   ─▶ Kafka: checkout.events.dlq   ─▶ Flink ─▶ Iceberg  checkout.events_dlq
                     └─ FastAPI  REST + WebSocket  (live status)
                              │
                              ▼
                     Next.js + React Flow dashboard   (web/)
                     Ingest ─▶ Process ─▶ Serve  (node turns red on quarantine) + incident log
```

The **Process** stage is the governance boundary: nothing reaches the Iceberg
lakehouse without passing the rules, and when the error rate crosses the
threshold the traffic is diverted to the DLQ while the main table is protected.

## The real stack (Docker) and how the pieces map

Everything runs locally on Docker — no cloud account needed. The components are
the genuine enterprise tools named in the spec:

| Layer            | Technology                         | Role |
|------------------|------------------------------------|------|
| Streaming log    | **Apache Kafka** (KRaft)           | durable, ordered, replayable event log |
| Object storage   | **MinIO**                          | S3-compatible store for the Iceberg warehouse |
| Table format     | **Apache Iceberg** (REST catalog)  | ACID tables + snapshots / time-travel |
| Stream ingestion | **Apache Flink**                   | consumes Kafka → appends to Iceberg in real-time |
| Rules engine     | **Python** (Great-Expectations-style) | in-flight data-quality assertions |
| Lineage UI       | **Next.js + React Flow**           | live pipeline graph + incident log |

The spec allows the rules module to be *"Great Expectations **or a custom Python
engine**"*; IceStream uses a small, dependency-free engine that mirrors GE's
expectation vocabulary (`expect_column_values_to_not_be_null`, …) so it is fully
unit-testable.

## Build roadmap

Built one feature branch per phase:

1. `feat/event-generator` — mock checkout stream + injected anomalies + Kafka producer
2. `feat/infra-compose` — Kafka + MinIO + Iceberg REST + Flink on Docker Compose
3. `feat/flink-ingestion` — Flink jobs: Kafka → Iceberg (main + DLQ tables)
4. `feat/rules-engine` — GE-style data-quality expectations
5. `feat/observability-service` — consumer + rules + circuit breaker + DLQ routing + API
6. `feat/lineage-ui` — Next.js + React Flow live dashboard
7. `feat/time-travel` — Iceberg snapshot queries + rollback to pre-anomaly state
8. `feat/polish-docs` — incident log, run scripts, docs

## License

Educational project for the Axlero Solutions internship program.
