# IceStream — Real-Time Lakehouse Observability

> Catch bad data the moment it enters the pipeline — not when a dashboard breaks
> in a board meeting.

IceStream is Project 2 of the Axlero *Advanced Data Analytics* track. It is a
**self-healing streaming data pipeline**: e-commerce checkout telemetry flows
through Kafka, a real-time observability service runs data-quality rules on every
record, and — the moment quality drops — a **circuit breaker** quarantines the bad
data to a Dead-Letter Queue instead of letting it corrupt the lakehouse. A live
**React Flow** dashboard shows which pipeline stage is healthy, degraded, or
quarantined, with an incident log of every pause and resume.

Everything runs locally on **Docker** — the genuine enterprise stack (Kafka,
Flink, Iceberg, MinIO), no cloud account required.

## Why this design

Traditional batch ETL catches bad data hours later, downstream, after it has
already poisoned reports. IceStream treats **data quality as a real-time
engineering concern**: every record is validated in-flight, the lakehouse's main
table only ever receives data that passed the rules, and the exact moment and
reason a pipeline was paused is captured — zero human intervention required.

## Architecture

```
  Event generator ─▶ Kafka: checkout.events.raw
  (mock checkouts,       │
   injected anomalies)    ▼
                     Observability service            (observability/)
                     ├─ rules engine (GE-style expectations)
                     ├─ circuit breaker (error rate > 2% ⇒ trip)
                     ├─ pipeline state + incident log
                     │        ├─ clean ─▶ Kafka: events.clean ─▶ Flink ─▶ Iceberg  checkout.events
                     │        └─ bad   ─▶ Kafka: events.dlq   ─▶ Flink ─▶ Iceberg  checkout.events_dlq
                     └─ FastAPI  REST + WebSocket  (live status)
                              │
                              ▼
                     Next.js + React Flow dashboard   (web/)
                     Ingest ─▶ Process ─▶ Serve  (node turns red on quarantine) + incident log
```

The **Process** stage is the governance boundary: nothing reaches the Iceberg
main table without passing the rules, and when the error rate crosses the
threshold the whole stream is diverted to the DLQ while the main table is
protected. Flink continuously appends each Kafka topic to its Iceberg table;
every checkpoint is a snapshot, so the lakehouse supports time-travel and
rollback.

## The real stack, and how the pieces map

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

## Prerequisites

- Docker (Desktop) — the daemon must be running
- Python 3.12 (`py -3.12` on Windows)
- Node 20+ (for the dashboard)

## Quickstart

```bash
# 1. Python env
py -3.12 -m venv .venv
.venv/Scripts/activate            # Windows  (source .venv/bin/activate on *nix)
pip install -r requirements.txt
cp .env.example .env

# 2. Bring up the whole backend in one step:
#    Docker stack -> Kafka topics -> Iceberg tables -> Flink ingestion job
./scripts/up.sh                   # (or ./scripts/up.ps1 on Windows PowerShell)

# 3. Start the observability service (consumes raw, routes clean/dlq, serves the API)
uvicorn observability.service:app --port 8020

# 4. Start the dashboard
cd web && npm install && npm run dev      # http://localhost:3002

# 5. Stream events (in another terminal)
python -m generator.produce
```

Tear down with `./scripts/down.sh` (add `--volumes` to wipe the warehouse).

Handy endpoints: dashboard `:3002` · observability API `:8020` · Flink UI
`:18081` · MinIO console `:9001` (admin / password).

## What you'll see

The generator injects anomalies on a repeating schedule — a burst of NULL
`tax_amount`, schema drift (renamed / stringified / dropped / extra columns), and
out-of-range values. As those bursts push the windowed error rate past 2%:

- the **Process** node turns red and the **Process → Serve** edge *pauses* — the
  main Iceberg table is protected;
- traffic diverts down the amber **Process → DLQ** edge;
- an **incident** opens (why it tripped, peak error rate, records quarantined);
- after enough healthy windows the breaker **auto-recovers**, the edge resumes,
  and the incident closes — no human intervention.

## Verify the localhost demo (Windows)

Start these in separate PowerShell terminals from the repository root:

```powershell
# Terminal 1: API + Kafka consumer
.\.venv\Scripts\python.exe -m uvicorn observability.service:app --host 127.0.0.1 --port 8020

# Terminal 2: dashboard
Set-Location web
npm run dev

# Terminal 3: send three anomaly cycles (the breaker should trip)
.\.venv\Scripts\python.exe -m generator.produce --rate 200 --count 3000
```

Open `http://localhost:3002`. The WebSocket indicator should say **live**. During
the anomaly cycles, the Process node turns red, the Serve path pauses, the DLQ
path activates, and an incident appears. To send enough clean events for the
two healthy recovery windows and resolve the incident, run from the repository
root:

```powershell
.\.venv\Scripts\python.exe -m generator.produce --rate 200 --count 400
```

Check the live API at `http://localhost:8020/state`, and verify Flink's Iceberg
tables with:

```powershell
.\.venv\Scripts\python.exe scripts\time_travel.py
.\.venv\Scripts\python.exe scripts\time_travel.py --table checkout.events_dlq
```

The script prints the row count at the first and latest snapshots, demonstrating
point-in-time reads without changing the streaming table. To verify rollback,
run the integration test; it creates and removes its own `checkout.tt_demo`
table, so it does not roll back live pipeline data:

```powershell
.\.venv\Scripts\python.exe -m pytest tests\test_time_travel.py -q
```

## Run the tests

```bash
pytest
```

The suite covers the generator's determinism + injected anomalies, the rules
engine, the circuit breaker (trip / quarantine / auto-recover / relapse), the
pipeline monitor + incident log, and the Iceberg/event schema parity. The
Iceberg time-travel test is an integration test: it runs when the Docker stack is
up and **skips automatically** otherwise, so the suite is green on a fresh
checkout.

## Time-travel & rollback

Every Flink checkpoint commits an Iceberg snapshot. Inspect the history, query
any past state, or roll back:

```bash
python scripts/time_travel.py                      # list snapshots + point-in-time counts
python scripts/time_travel.py --rollback <id>      # undo later commits
```

Rollback changes the selected table's current state. Use the isolated
`test_time_travel.py` integration test for a safe rollback demonstration; only
run the CLI rollback against a live pipeline table when you intentionally want
to undo its later commits.

## Repository layout

```
Ice-Stream/
├─ generator/     mock checkout stream + injected anomalies + Kafka producer  (Phase 1)
├─ docker-compose.yml   Kafka + MinIO + Iceberg REST + Flink                  (Phase 2–3)
├─ lakehouse/     Iceberg catalog, table schemas, time-travel                 (Phase 2, 7)
├─ flink/         Flink SQL: Kafka -> Iceberg ingestion                       (Phase 3)
├─ observability/ rules engine · circuit breaker · pipeline + incident log · API (Phase 4–5)
├─ web/           Next.js + React Flow live dashboard                         (Phase 6)
├─ scripts/       up/down, init topics/tables, submit Flink, time-travel
├─ infra/flink/   Flink image (Iceberg + Kafka + Hadoop jars)
└─ tests/         determinism / rules / breaker / parity / time-travel evals
```

## Notes

- **Ports:** the Flink UI is published on **18081** (host 8081/8082 are commonly
  taken). Change the mapping in `docker-compose.yml` if needed.
- **Catalog persistence:** the Iceberg REST fixture stores its catalog in a
  container-local SQLite file (the default `:memory:` is per-connection and drops
  the catalog under a pool). The durable data lives in MinIO; after an
  `iceberg-rest` restart, re-run `python scripts/init_lakehouse.py`.
- **Windows:** `pyiceberg-core` (partitioned writes) and `tzdata` (timezone data)
  are in `requirements.txt` and needed for Python Iceberg writes.

## Build roadmap — all complete

1. ✅ `feat/event-generator` — mock checkout stream + injected anomalies + Kafka producer
2. ✅ `feat/infra-compose` — Kafka + MinIO + Iceberg REST on Docker
3. ✅ `feat/flink-ingestion` — Flink jobs: Kafka → Iceberg (main + DLQ tables)
4. ✅ `feat/rules-engine` — GE-style data-quality expectations
5. ✅ `feat/observability-service` — consumer + rules + circuit breaker + DLQ routing + API
6. ✅ `feat/lineage-ui` — Next.js + React Flow live dashboard
7. ✅ `feat/time-travel` — Iceberg snapshot queries + rollback
8. ✅ `feat/polish-docs` — up/down scripts, run guide, docs

## License

Educational project for the Axlero Solutions internship program.
