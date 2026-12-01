# IceStream dashboard

A Next.js + React Flow dashboard for the IceStream pipeline. It renders the live
lineage graph (**Kafka → Process → Iceberg**, with a DLQ branch), live event,
quality-error, and throughput charts, and the incident log, streamed from the
observability service over a WebSocket.

## Run

```bash
cd web
npm install
cp .env.local.example .env.local      # point NEXT_PUBLIC_API_URL at the service
npm run dev                           # http://localhost:3002
```

Requires the backend running first:
- the Docker stack — `docker compose up -d` (Kafka, MinIO, Iceberg, Flink)
- the observability service — `uvicorn observability.service:app --port 8020`
- a stream — `python -m generator.produce`

## What it shows

- **Status banner** — healthy (flowing to the lakehouse) vs. degraded (stream
  quarantined to the DLQ while the circuit breaker is tripped).
- **Lineage graph** — each node is colored by live status; the Process node turns
  red and the Process→Serve edge pauses the moment the breaker trips, with traffic
  diverted down the amber Process→DLQ edge. Click any node or edge to inspect its
  role; pan, zoom, use the minimap, or fit the graph with the canvas controls.
- **Live charts** — one-second client-side samples for clean/quarantined events,
  the data-quality error rate against the breaker threshold, and events per
  second. Charts retain the most recent 24 seconds in the browser session.
- **Incident log** — every pause/resume: why it tripped, the peak error rate, how
  many records were quarantined, and when it recovered.

Live updates arrive over `WS /ws`; if the socket drops, the UI falls back to
polling `GET /state` and reconnects automatically.

## Security note

`npm audit` flags Next.js server-side advisories (Image Optimizer, Server
Components, middleware/rewrites). This app uses **none** of those — it is entirely
client-rendered (`'use client'`), with no image optimization, server actions,
middleware, or rewrites — so the flagged surfaces are not reachable here.
