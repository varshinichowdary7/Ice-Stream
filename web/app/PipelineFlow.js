"use client";

import { useMemo } from "react";
import ReactFlow, { Background, Handle, Position } from "reactflow";

// Fixed layout: Ingest -> Process, then Process fans out to Serve (main) and DLQ.
const POS = {
  ingest: { x: 0, y: 150 },
  process: { x: 270, y: 150 },
  serve: { x: 560, y: 60 },
  dlq: { x: 560, y: 250 },
};

function PipelineNode({ data }) {
  return (
    <div className={`node s-${data.status}`}>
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
  const nodes = useMemo(
    () =>
      (graph?.nodes || []).map((n) => ({
        id: n.id,
        type: "pipeline",
        position: POS[n.id] || { x: 0, y: 0 },
        draggable: false,
        data: {
          label: n.label,
          sublabel: n.sublabel,
          // amber styling for an active DLQ node, red for quarantine/paused
          status: n.id === "dlq" && n.status === "active" ? "active-dlq" : n.status,
        },
      })),
    [graph]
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
          animated: e.status === "active",
          style: { stroke, strokeWidth: e.status === "idle" ? 1.2 : 2.2 },
        };
      }),
    [graph]
  );

  return (
    <div className="flow">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.22 }}
        nodesDraggable={false}
        nodesConnectable={false}
        elementsSelectable={false}
        panOnDrag={false}
        zoomOnScroll={false}
        zoomOnDoubleClick={false}
        zoomOnPinch={false}
        preventScrolling={false}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={18} size={1} color="var(--border)" />
      </ReactFlow>
    </div>
  );
}
