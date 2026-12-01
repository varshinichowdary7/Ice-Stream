"use client";

import { useEffect, useRef, useState } from "react";

import LiveCharts from "./LiveCharts";
import PipelineFlow from "./PipelineFlow";

const API = process.env.NEXT_PUBLIC_API_URL || "http://localhost:8020";
const WS_URL = API.replace(/^http/, "ws") + "/ws";
const HISTORY_LIMIT = 60;

const num = (x) => (x ?? 0).toLocaleString();
const pct = (x) => `${((x ?? 0) * 100).toFixed(1)}%`;
const clock = (iso) => {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleTimeString();
  } catch {
    return iso;
  }
};

export default function Home() {
  const [snap, setSnap] = useState(null);
  const [conn, setConn] = useState("connecting");
  const [history, setHistory] = useState([]);
  const wsRef = useRef(null);
  const pollRef = useRef(null);
  const snapRef = useRef(null);
  const previousSampleRef = useRef(null);

  snapRef.current = snap;

  useEffect(() => {
    let stopped = false;

    const stopPolling = () => {
      if (pollRef.current) {
        clearInterval(pollRef.current);
        pollRef.current = null;
      }
    };
    const startPolling = () => {
      if (pollRef.current) return;
      pollRef.current = setInterval(async () => {
        try {
          const r = await fetch(`${API}/state`);
          if (r.ok) setSnap(await r.json());
        } catch {
          /* service down — keep trying */
        }
      }, 1000);
    };

    const connect = () => {
      if (stopped) return;
      let ws;
      try {
        ws = new WebSocket(WS_URL);
      } catch {
        setConn("down");
        startPolling();
        return;
      }
      wsRef.current = ws;
      ws.onopen = () => {
        setConn("live");
        stopPolling();
      };
      ws.onmessage = (e) => {
        try {
          setSnap(JSON.parse(e.data));
        } catch {
          /* ignore malformed frame */
        }
      };
      ws.onclose = () => {
        if (stopped) return;
        setConn("down");
        startPolling();
        setTimeout(connect, 2500);
      };
      ws.onerror = () => ws.close();
    };

    connect();
    return () => {
      stopped = true;
      stopPolling();
      if (wsRef.current) wsRef.current.close();
    };
  }, []);

  useEffect(() => {
    const timer = setInterval(() => {
      const current = snapRef.current;
      if (!current) return;

      const now = Date.now();
      const totals = current.totals || {};
      const previous = previousSampleRef.current;
      const elapsed = previous ? Math.max((now - previous.at) / 1000, 0.001) : 1;
      const processedDelta = previous
        ? Math.max(0, (totals.processed || 0) - previous.processed)
        : 0;
      const cleanDelta = previous
        ? Math.max(0, (totals.clean || 0) - previous.clean)
        : 0;
      const quarantinedDelta = previous
        ? Math.max(0, (totals.quarantined || 0) - previous.quarantined)
        : 0;

      previousSampleRef.current = {
        at: now,
        processed: totals.processed || 0,
        clean: totals.clean || 0,
        quarantined: totals.quarantined || 0,
      };
      setHistory((points) => [
        ...points,
        {
          at: now,
          clean: cleanDelta / elapsed,
          quarantined: quarantinedDelta / elapsed,
          throughput: processedDelta / elapsed,
          errorRate: current.window_error_rate || 0,
        },
      ].slice(-HISTORY_LIMIT));
    }, 1000);

    return () => clearInterval(timer);
  }, []);

  const healthy = snap ? snap.healthy : true;
  const totals = snap?.totals || {};
  const incidents = snap?.incidents || [];
  const threshold = snap?.config?.error_threshold ?? 0.02;

  return (
    <main className="wrap">
      <header className="top">
        <div className="brand">
          <span className="logo" />
          <div>
            <h1>IceStream</h1>
            <div className="tag">Real-time lakehouse observability · self-healing pipeline</div>
          </div>
        </div>
        <div className={`conn ${conn === "live" ? "live" : conn === "down" ? "down" : ""}`}>
          <span className="dot" />
          {conn === "live" ? "live" : conn === "down" ? "reconnecting…" : "connecting…"}
        </div>
      </header>

      <section className={`banner ${healthy ? "ok" : "bad"}`}>
        <span className="pulse" />
        <div>
          <div className="headline">
            {healthy ? "Pipeline healthy — data flowing to the lakehouse" : "Quality degraded — stream quarantined to DLQ"}
          </div>
          <div className="detail">
            {snap
              ? healthy
                ? `Last window error rate ${pct(snap.window_error_rate)} (threshold ${pct(threshold)}).`
                : `Error rate crossed ${pct(threshold)} — the circuit breaker is protecting the main table.`
              : "Connecting to the observability service…"}
          </div>
        </div>
        <span className="state-chip">{snap?.state || "—"}</span>
      </section>

      <section className="tiles">
        <Tile k="Processed" v={num(totals.processed)} />
        <Tile k="Clean → lakehouse" v={num(totals.clean)} tone="ok" />
        <Tile k="Quarantined → DLQ" v={num(totals.quarantined)} tone={totals.quarantined ? "bad" : null} />
        <Tile k="Window error rate" v={snap ? pct(snap.window_error_rate) : "—"} tone={!healthy ? "bad" : null} />
        <Tile k="Breaker trips" v={num(snap?.trips)} />
        <Tile k="Windows evaluated" v={num(snap?.windows_evaluated)} />
      </section>

      <LiveCharts
        points={history}
        errorRate={snap?.window_error_rate || 0}
        threshold={threshold}
      />

      <section className="grid2">
        <div className="panel lineage-panel">
          <div className="panel-heading">
            <div>
              <h2>Pipeline lineage</h2>
              <p>Click a node or edge for details · drag to pan · scroll to zoom</p>
            </div>
            <span className={`lineage-state ${healthy ? "is-healthy" : "is-paused"}`}>
              {healthy ? "FLOWING" : "CIRCUIT OPEN"}
            </span>
          </div>
          <PipelineFlow graph={snap?.graph} />
        </div>

        <div className="panel">
          <h2>Incident log</h2>
          <div className="incidents">
            {incidents.length === 0 && (
              <div className="empty">No incidents yet — quality is within threshold.</div>
            )}
            {incidents.map((inc) => {
              const open = !inc.closed_at;
              return (
                <div key={inc.id} className={`incident ${open ? "open" : "closed"}`}>
                  <div className="ihead">
                    <span className="sev" />
                    <span className="ireason">Incident #{inc.id}</span>
                    <span className="badge">{open ? "ONGOING" : "RESOLVED"}</span>
                  </div>
                  <div className="imeta">
                    {inc.reason}
                    <br />
                    paused {clock(inc.opened_at)} · {open ? "still degraded" : `resumed ${clock(inc.closed_at)}`}
                    <br />
                    peak error {pct(inc.peak_error_rate)} · {num(inc.records_quarantined)} records quarantined
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      </section>

      <p className="hint">
        Start the stream with <code>python -m generator.produce</code> and watch the{" "}
        <strong>Process</strong> node turn red and the <strong>Serve</strong> edge pause whenever the
        injected anomalies push the error rate past the threshold — then recover on its own.
      </p>
    </main>
  );
}

function Tile({ k, v, tone }) {
  return (
    <div className="tile">
      <div className="k">{k}</div>
      <div className={`v ${tone || ""}`}>{v}</div>
    </div>
  );
}
