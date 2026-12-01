"use client";

const WIDTH = 640;
const HEIGHT = 170;
const PAD = { top: 12, right: 12, bottom: 24, left: 38 };
const PLOT_WIDTH = WIDTH - PAD.left - PAD.right;
const PLOT_HEIGHT = HEIGHT - PAD.top - PAD.bottom;

function scalePoints(values, maxValue) {
  const max = Math.max(maxValue, 1);
  return values.map((value, index) => ({
    x: PAD.left + (values.length < 2 ? PLOT_WIDTH / 2 : (index / (values.length - 1)) * PLOT_WIDTH),
    y: PAD.top + PLOT_HEIGHT - (Math.max(0, value) / max) * PLOT_HEIGHT,
    value,
  }));
}

function grid(maxValue, format) {
  return [0, 0.5, 1].map((ratio) => {
    const y = PAD.top + PLOT_HEIGHT * (1 - ratio);
    return (
      <g key={ratio}>
        <line x1={PAD.left} x2={WIDTH - PAD.right} y1={y} y2={y} className="chart-gridline" />
        <text x={PAD.left - 7} y={y + 4} textAnchor="end" className="chart-axis-label">
          {format(maxValue * ratio)}
        </text>
      </g>
    );
  });
}

function ChartCard({ title, value, detail, children, legend }) {
  return (
    <article className="chart-card">
      <div className="chart-heading">
        <div>
          <h3>{title}</h3>
          <div className="chart-detail">{detail}</div>
        </div>
        <div className="chart-value">{value}</div>
      </div>
      {children}
      <div className="chart-legend">
        {legend.map((item) => (
          <span key={item.label}>
            <i className={`legend-dot ${item.tone}`} />
            {item.label}
          </span>
        ))}
      </div>
    </article>
  );
}

export default function LiveCharts({ points, errorRate, threshold }) {
  const recent = points.slice(-24);
  const eventMax = Math.max(5, ...recent.map((point) => Math.max(point.clean, point.quarantined)));
  const eventX = recent.map((_, index) =>
    PAD.left + (recent.length < 2 ? PLOT_WIDTH / 2 : (index / (recent.length - 1)) * PLOT_WIDTH)
  );
  const barWidth = Math.max(2, Math.min(10, PLOT_WIDTH / Math.max(recent.length, 1) / 3));
  const qualityMax = Math.max(threshold * 2, 0.05, ...recent.map((point) => point.errorRate));
  const qualityPoints = scalePoints(recent.map((point) => point.errorRate), qualityMax);
  const qualityPath = qualityPoints.map((point, index) =>
    `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`
  ).join(" ");
  const qualityThresholdY = PAD.top + PLOT_HEIGHT - (threshold / qualityMax) * PLOT_HEIGHT;
  const throughputMax = Math.max(10, ...recent.map((point) => point.throughput));
  const throughputPoints = scalePoints(recent.map((point) => point.throughput), throughputMax);
  const throughputPath = throughputPoints.map((point, index) =>
    `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`
  ).join(" ");
  const last = recent[recent.length - 1];
  const formatCount = (value) => Math.round(value).toLocaleString();
  const formatRate = (value) => `${(value * 100).toFixed(value < 0.01 ? 2 : 1)}%`;

  return (
    <section className="charts-section" aria-label="Live pipeline charts">
      <div className="section-heading">
        <div>
          <h2>Live stream analytics</h2>
          <p>One-second samples · latest 24 seconds</p>
        </div>
        <span className="sampling-pill">LIVE · 1s</span>
      </div>
      <div className="charts-grid">
        <ChartCard
          title="Event volume"
          value={last ? `${formatCount(last.clean + last.quarantined)} /s` : "—"}
          detail="Clean events and quarantined events per second"
          legend={[{ label: "Clean", tone: "clean" }, { label: "Quarantined", tone: "quarantine" }]}
        >
          <svg className="live-chart" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="Clean and quarantined event volume per second">
            {grid(eventMax, formatCount)}
            {recent.map((point, index) => {
              const center = eventX[index];
              const baseY = PAD.top + PLOT_HEIGHT;
              const cleanHeight = (point.clean / eventMax) * PLOT_HEIGHT;
              const quarantineHeight = (point.quarantined / eventMax) * PLOT_HEIGHT;
              return (
                <g key={point.at}>
                  <rect x={center - barWidth - 1} y={baseY - cleanHeight} width={barWidth} height={cleanHeight} rx="2" className="bar-clean">
                    <title>{`${point.clean} clean events`}</title>
                  </rect>
                  <rect x={center + 1} y={baseY - quarantineHeight} width={barWidth} height={quarantineHeight} rx="2" className="bar-quarantine">
                    <title>{`${point.quarantined} quarantined events`}</title>
                  </rect>
                </g>
              );
            })}
            <text x={PAD.left} y={HEIGHT - 5} className="chart-axis-label">24s ago</text>
            <text x={WIDTH - PAD.right} y={HEIGHT - 5} textAnchor="end" className="chart-axis-label">now</text>
          </svg>
        </ChartCard>

        <ChartCard
          title="Data quality errors"
          value={formatRate(errorRate)}
          detail="Latest window error rate · dashed line is trip threshold"
          legend={[{ label: "Error rate", tone: "error" }, { label: `Threshold ${formatRate(threshold)}`, tone: "threshold" }]}
        >
          <svg className="live-chart" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="Data quality error rate over time">
            {grid(qualityMax, formatRate)}
            <line x1={PAD.left} x2={WIDTH - PAD.right} y1={qualityThresholdY} y2={qualityThresholdY} className="threshold-line" />
            {qualityPath && <path d={qualityPath} className="quality-line" />}
            {qualityPoints.map((point, index) => (
              <circle key={recent[index].at} cx={point.x} cy={point.y} r="3" className="quality-point">
                <title>{formatRate(point.value)} error rate</title>
              </circle>
            ))}
            <text x={PAD.left} y={HEIGHT - 5} className="chart-axis-label">24s ago</text>
            <text x={WIDTH - PAD.right} y={HEIGHT - 5} textAnchor="end" className="chart-axis-label">now</text>
          </svg>
        </ChartCard>

        <ChartCard
          title="Ingest throughput"
          value={last ? `${last.throughput.toFixed(1)} eps` : "—"}
          detail="Events processed per second"
          legend={[{ label: "Events / second", tone: "throughput" }]}
        >
          <svg className="live-chart" viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img" aria-label="Ingest throughput in events per second">
            {grid(throughputMax, formatCount)}
            {throughputPath && <path d={`${throughputPath} L ${throughputPoints[throughputPoints.length - 1]?.x ?? PAD.left} ${PAD.top + PLOT_HEIGHT} L ${throughputPoints[0]?.x ?? PAD.left} ${PAD.top + PLOT_HEIGHT} Z`} className="throughput-area" />}
            {throughputPath && <path d={throughputPath} className="throughput-line" />}
            <text x={PAD.left} y={HEIGHT - 5} className="chart-axis-label">24s ago</text>
            <text x={WIDTH - PAD.right} y={HEIGHT - 5} textAnchor="end" className="chart-axis-label">now</text>
          </svg>
        </ChartCard>
      </div>
    </section>
  );
}
