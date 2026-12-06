// Generates docker/grafana/dashboards/resale-market.json: node docker/grafana/generate-dashboard.mjs docker/grafana/dashboards/resale-market.json
import { writeFileSync } from "node:fs";
const ds = { type: "prometheus", uid: "prometheus" };
const skip = 'route!~"/(metrics|health|ready)"';
let id = 0;
const ts = (title, x, y, w, targets, unit, description) => ({
  id: ++id, type: "timeseries", title, description, datasource: ds,
  gridPos: { x, y, w, h: 8 },
  fieldConfig: { defaults: { unit, custom: { lineWidth: 1, fillOpacity: 10, showPoints: "never" } }, overrides: [] },
  options: { legend: { displayMode: "list", placement: "bottom" }, tooltip: { mode: "multi", sort: "desc" } },
  targets: targets.map(([expr, legendFormat], i) => ({ datasource: ds, expr, legendFormat, refId: String.fromCharCode(65 + i) }))
});
const stat = (title, x, y, w, expr, description, red) => ({
  id: ++id, type: "stat", title, description, datasource: ds,
  gridPos: { x, y, w, h: 4 },
  fieldConfig: { defaults: { unit: "short", thresholds: { mode: "absolute", steps: [{ color: "green", value: null }, { color: "red", value: red }] } }, overrides: [] },
  options: { colorMode: "background", graphMode: "none", reduceOptions: { calcs: ["lastNotNull"] } },
  targets: [{ datasource: ds, expr, refId: "A" }]
});
const row = (title, y) => ({ id: ++id, type: "row", title, collapsed: false, gridPos: { x: 0, y, w: 24, h: 1 }, panels: [] });

const panels = [
  row("HTTP", 0),
  ts("Request rate by route", 0, 1, 8, [[`sum by (job, method, route) (rate(http_server_request_duration_seconds_count{${skip}}[1m]))`, "{{job}} {{method}} {{route}}"]], "reqps",
     "Requests per second, per service and route template. Health checks and scrapes are excluded."),
  ts("p99 latency by route", 8, 1, 8, [[`histogram_quantile(0.99, sum by (le, job, route) (rate(http_server_request_duration_seconds_bucket{${skip}}[1m])))`, "{{job}} {{route}}"]], "s",
     "99th percentile of time to response headers, from the request histogram."),
  ts("Server errors (5xx)", 16, 1, 8, [[`sum by (job, route) (rate(http_server_request_duration_seconds_count{status=~"5.."}[1m])) or on() vector(0)`, "{{job}} {{route}}"]], "reqps",
     "5xx responses per second. 4xx (validation, conflicts) are normal business outcomes and not shown."),
  row("Events: outbox → Kafka → consumers", 9),
  ts("Outbox backlog", 0, 10, 8, [["outbox_backlog_events", "{{job}}"], ["outbox_oldest_unpublished_age_seconds", "{{job}} oldest (s)"]], "short",
     "Rows written but not yet published to Kafka, and the age of the oldest. A growing age means the relay is stuck (e.g. Kafka down)."),
  ts("Consumer lag", 8, 10, 8, [["sum by (job, topic, group) (consumer_lag_records)", "{{job}} {{topic}}"]], "short",
     "Records not yet committed (end offset minus committed offset). Grows when a consumer is slow or blocked, e.g. its database is down."),
  ts("Consumed records by outcome", 16, 10, 8, [["sum by (job, topic, outcome) (rate(consumer_records_total[1m]))", "{{job}} {{topic}} {{outcome}}"]], "ops",
     "applied, duplicate (redelivery skipped) or dead_lettered."),
  stat("Dead-lettered (24h)", 0, 18, 6, 'sum(increase(consumer_records_total{outcome="dead_lettered"}[24h])) or vector(0)', "Records sent to a .dlq topic in the last 24 hours. Should be 0.", 1),
  stat("Reconciliation anomalies", 6, 18, 6, 'sum(reconciliation_stuck_reservations{result="anomaly"}) or vector(0)', "Stuck reservations whose order is missing from the view or CONFIRMED, as of the latest run. Needs a human.", 1),
  stat("Orders in PAYMENT_UNKNOWN", 12, 18, 6, 'sum(saga_open_orders{status="PAYMENT_UNKNOWN"}) or vector(0)', "Orders waiting for the payment provider to answer.", 1),
  stat("Published events (1h)", 18, 18, 6, "sum(increase(outbox_published_events_total[1h])) or vector(0)", "Events published from all outboxes in the last hour.", 1e12),
  row("Checkout saga", 22),
  ts("Saga outcomes per minute", 0, 23, 12, [["sum by (status) (increase(saga_status_changes_total[1m]))", "{{status}}"]], "short",
     "Order status changes per minute: CONFIRMED, REJECTED (listing taken), CANCELLED (payment failed), PAYMENT_UNKNOWN."),
  ts("Open orders by status", 12, 23, 12, [["saga_open_orders", "{{status}}"]], "short",
     "Orders whose saga has not finished. CANCELLED here means the release is still pending."),
  row("Resources", 31),
  ts("DB connection pool", 0, 32, 8, [['db_pool_connections{state=~"active|pending|max"}', "{{pool}} {{state}}"]], "short",
     "Connections in use and threads waiting for one. active = max with pending > 0 means the pool is the bottleneck."),
  ts("Heap used", 8, 32, 8, [['sum by (job) (jvm_memory_used_bytes{area="heap"})', "{{job}}"]], "bytes", ""),
  ts("Live threads", 16, 32, 8, [["jvm_threads_current", "{{job}}"]], "short", "")
];

const dashboard = {
  uid: "resale-market", title: "resale-market", tags: ["resale-market"], timezone: "browser",
  schemaVersion: 39, version: 1, editable: true, refresh: "5s",
  time: { from: "now-15m", to: "now" }, panels
};
writeFileSync(process.argv[2], JSON.stringify(dashboard, null, 2) + "\n");
console.log(`${panels.length} panels`);
