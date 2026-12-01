"use client";

import { useMemo, useState } from "react";
import ReactFlow, { Background, Controls, Handle, MiniMap, Position } from "reactflow";

// Fixed layout: Ingest -> Process, then Process fans out to Serve (main) and DLQ.
const POS = {
  ingest: { x: 0, y: 150 },
  process: { x: 270, y: 150 },
  serve: { x: 560, y: 60 },
  dlq: { x: 560, y: 250 },
};

const NODE_DETAILS = {
  ingest: {
    title: "Kafka · checkout.events.raw",
    detail: "The event generator publishes checkout records here. The observability consumer validates every record before routing it.",
  },
  process: {
    title: "Process · quality rules + circuit breaker",
    detail: "Clean records continue to Iceberg. Bad records, and all records while the breaker is open, are sent to the Dead-Letter Queue.",
  },
  serve: {
    title: "Iceberg · checkout.events",
    detail: "The clean, validated stream is committed to the Iceberg events table by Flink. This path pauses while the breaker is open.",
  },
  dlq: {
    title: "Kafka DLQ → Iceberg · checkout.events_dlq",
    detail: "Quarantined records and their violation reasons are retained in the DLQ table for inspection and replay.",
  },
};

const EDGE_DETAILS = {
  "ingest-process": {
    title: "Kafka raw → Process",
    detail: "Raw checkout events enter validation and circuit-breaker evaluation.",
  },
  "process-serve": {
    title: "Process → Iceberg",
    detail: "Validated records flow to the main Iceberg table. This edge pauses when the error threshold is exceeded.",
  },
  "process-dlq": {
    title: "Process → Dead-Letter Queue",
    detail: "Bad records and breaker-open traffic are quarantined instead of reaching the main table.",
  },
};

const DISPLAY = {
  ingest: { label: "Kafka", sublabel: "checkout.events.raw" },
  process: { label: "Process", sublabel: "Rules + Circuit Breaker" },
  serve: { label: "Iceberg", sublabel: "checkout.events" },
  dlq: { label: "Dead-Letter Queue", sublabel: "checkout.events_dlq" },
};

function PipelineNode({ data }) {
  return (
    <div className={`node s-${data.status} ${data.selected ? "is-selected" : ""}`}>
      <Handle type="target" position={Position.Left} style={{ opacity: 0 }} />
      <div className="nrow">
        <span className="ndot" />
        <span className="nlabel">{data.label}</span>
        <span className="nstatus">{data.status}</span>
      </div>
      <div className="nsub">{data.sublabel}</div>
      <Handle type="source" position={Position.Right} style={{ opacity: 0 }} />
    </div>
  );
}

const nodeTypes = { pipeline: PipelineNode };

export default function PipelineFlow({ graph }) {
  const [selected, setSelected] = useState({ type: "node", id: "process" });

  const nodes = useMemo(
    () =>
      (graph?.nodes || []).map((n) => ({
        id: n.id,
        type: "pipeline",
        position: POS[n.id] || { x: 0, y: 0 },
        draggable: false,
        selectable: true,
        data: {
          label: DISPLAY[n.id]?.label || n.label,
          sublabel: DISPLAY[n.id]?.sublabel || n.sublabel,
          // amber styling for an active DLQ node, red for quarantine/paused
          status: n.id === "dlq" && n.status === "active" ? "active-dlq" : n.status,
          selected: selected.type === "node" && selected.id === n.id,
        },
      })),
    [graph, selected]
  );

  const edges = useMemo(
    () =>
      (graph?.edges || []).map((e) => {
        let stroke = "var(--ink-3)";
        if (e.status === "active") stroke = e.target === "dlq" ? "var(--warn)" : "var(--accent)";
        else if (e.status === "paused") stroke = "var(--bad)";
        return {
          id: e.id,
          source: e.source,
          target: e.target,
          label: e.id === "process-serve" ? "clean" : e.id === "process-dlq" ? "quarantined" : "raw events",
          animated: e.status === "active",
          selectable: true,
          labelStyle: { fill: "var(--ink-2)", fontSize: 10, fontWeight: 600 },
          labelBgStyle: { fill: "var(--surface)", fillOpacity: 0.95 },
          style: { stroke, strokeWidth: e.status === "idle" ? 1.2 : 2.2 },
        };
      }),
    [graph]
  );

  const selectedDetails = selected.type === "edge"
    ? EDGE_DETAILS[selected.id]
    : NODE_DETAILS[selected.id];

  return (
    <>
      <div className="flow">
        <ReactFlow
          nodes={nodes}
          edges={edges}
          nodeTypes={nodeTypes}
          fitView
          fitViewOptions={{ padding: 0.22 }}
          nodesDraggable={false}
          nodesConnectable={false}
          elementsSelectable
          panOnDrag
          zoomOnScroll
          zoomOnDoubleClick
          zoomOnPinch
          preventScrolling={false}
          onNodeClick={(_, node) => setSelected({ type: "node", id: node.id })}
          onEdgeClick={(_, edge) => setSelected({ type: "edge", id: edge.id })}
          onPaneClick={() => setSelected({ type: "node", id: "process" })}
          proOptions={{ hideAttribution: true }}
        >
          <Background gap={18} size={1} color="var(--border)" />
          <MiniMap
            pannable
            zoomable
            nodeColor={(node) => node.data.status === "quarantined" || node.data.status === "paused"
              ? "var(--bad)"
              : node.data.status === "active-dlq"
                ? "var(--warn)"
                : "var(--accent)"}
          />
          <Controls showInteractive={false} />
        </ReactFlow>
      </div>
      {selectedDetails && (
        <div className="lineage-detail" aria-live="polite">
          <span className={`detail-indicator ${selected.type}`} />
          <div>
            <strong>{selectedDetails.title}</strong>
            <p>{selectedDetails.detail}</p>
          </div>
        </div>
      )}
    </>
  );
}
