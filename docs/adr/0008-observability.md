# ADR 0008: Observability: correlated logs and Prometheus metrics

- Status: accepted
- Date: 2026-12-06

## Context

A checkout crosses four services, two Kafka topics and three databases, partly asynchronously. To answer "what happened to this order?" and "is the system healthy right now?" we need:

- logs that can be joined across services for one request
- numbers for rates, latencies, backlogs and lag that can be graphed and alerted on

## Decisions

### 1. One correlation id, carried everywhere, in every log line

- **HTTP:** `X-Correlation-Id` is taken from the request (or generated), echoed in the response, and forwarded by the saga on its calls to Listings and payments-mock (Stage 3).
- **Kafka:** the id is in every event envelope. The outbox relay now also sets it as a record header (`X-Correlation-Id`, plus `event-type`). Tools such as Kafka UI and the DLQ then show it without parsing, and even an undecodable record can be traced.
- **Logs:** JSON lines (logback's `JsonEncoder`). The id is put into the log context (MDC) through log4cats' structured logger, so it is a field (`mdc.correlationId`), not text inside the message.
  - **HTTP:** a middleware logs one line per request (method, route, status, duration). `/health`, `/ready` and `/metrics` are not logged.
  - **Saga:** each step logs the order's id; changes at INFO, retries at WARN.
  - **Consumers:** each record logs Applied, Skipped duplicate or dead-lettered.
  - **Relay:** each published event at DEBUG, since it duplicates what the consumers log.
  - **Reconciliation:** each finding is logged with the order's id when the view knows it.

Verified live: one checkout (`X-Correlation-Id: trace-checkout-42`) appears in the logs of all four services:
- the HTTP request and every saga step in Orders
- Listings' reserve and mark-sold calls, and its consumer applying `OrderCreated` and `OrderConfirmed`
- the charge in payments-mock
- Feed applying `ListingReserved` and `ListingSold`

**Tracing (OpenTelemetry) is not added.** With one id that crosses every hop, `grep`/`jq` over the logs answers "what happened to this checkout". Spans would add timing per hop and a waterfall view. That needs an agent or SDK and a collector plus a backend (Jaeger/Tempo) in Compose. It is the natural next step if latency analysis across services becomes the question. The correlation id would become (or be linked to) the trace id.

### 2. Metrics: the Prometheus Java client, exposed on `/metrics`

**Library.** `io.prometheus:prometheus-metrics-*` 1.x: core, the text exposition format, and JVM instrumentation.

| Option | Why not chosen |
| --- | --- |
| http4s-prometheus-metrics | covers only HTTP; we need the same registry for outbox, consumers and saga anyway, and its route labels need per-route classifiers |
| Micrometer | a facade over the same client; worthwhile with several backends, here only Prometheus |
| OpenTelemetry metrics SDK | needs a collector or exporter setup; more moving parts than the scrape model |

The client is a plain Java library. It is wrapped in `common/metrics/Metrics` with one registry per service instance, created at startup and passed to the components (tests use a fresh, unregistered registry).

**What is measured.**

| Metric | Type | Labels | Answers |
| --- | --- | --- | --- |
| `http_server_request_duration_seconds` | histogram (classic buckets 5 ms – 10 s) | `method`, `route`, `status` | request rate, error rate, p50/p99 per endpoint |
| `outbox_backlog_events`, `outbox_oldest_unpublished_age_seconds` | gauge, sampled every 5 s | `table` | is the relay keeping up / stuck (Kafka down) |
| `outbox_published_events_total` | counter | `topic` | events per second into Kafka |
| `consumer_lag_records` | gauge, sampled every 5 s | `topic`, `group` | is a consumer behind or blocked |
| `consumer_records_total` | counter | `topic`, `group`, `outcome` (`applied`, `duplicate`, `dead_lettered`) | throughput, redeliveries, DLQ count |
| `saga_status_changes_total` | counter | `status` | checkout outcomes: confirmed / rejected / cancelled / payment unknown |
| `saga_step_failures_total` | counter | `step` | which dependency is failing |
| `saga_open_orders` | gauge, sampled | `status` | orders in flight, e.g. stuck in `PAYMENT_UNKNOWN` |
| `reconciliation_reservations_total`, `reconciliation_stuck_reservations` | counter, gauge | `result` | released / in progress / anomaly (should stay 0) |
| JVM (`jvm_memory_*`, `jvm_threads_*`, GC) | various | | resource use |

Choices worth noting:

- **Route labels are templates** (`/listings/{id}/reserve`): UUIDs and very long segments are replaced, so the label has a bounded number of values. Per-id labels would create a time series per listing.
- **One histogram gives rate, errors and latency.** `_count` by status gives rate and errors, and `_bucket` gives quantiles with `histogram_quantile`. The buckets go up to 10 s, which is enough to see a timed-out payment call; the mock's simulated hang of 30 s shows as ">10 s".
- **Backlog, lag and open orders are sampled by a background fiber every 5 s**, not computed inside the scrape. A scrape must not run SQL or call Kafka while holding the HTTP request, and a slow database must not make `/metrics` time out.
- **Lag is end offset minus committed offset** on the partitions this instance owns (queried through the consumer). Unlike the client's `records-lag`, this also counts records fetched but still being processed or retried. A partition blocked by a database outage therefore shows up as lag. Prometheus sums the instances.
- **The DLQ count is a consumer outcome, not a separate metric.** It is counted where the decision is made, with the topic and group.

### 3. Prometheus and Grafana in Docker Compose

- **Prometheus** (`v3.16.0`) scrapes the four services on the host (`host.docker.internal:8081–8084`) every 5 s; the services normally run with `sbt …/run` on the host.
- **Grafana** (`13.0.14`) is provisioned from files: the Prometheus datasource and one dashboard, `docker/grafana/dashboards/resale-market.json`. The dashboard is generated, committed, and opened as the home page.
- **Dashboard panels:**
  - HTTP: request rate, p99 latency, 5xx
  - events: outbox backlog and oldest age, consumer lag, consumed records by outcome
  - stats: dead-lettered in the last 24 h, reconciliation anomalies, orders in `PAYMENT_UNKNOWN`, published events
  - saga: outcomes and open orders
  - JVM: heap and threads
- Anonymous admin access is for local use only.

## Consequences

- Every component that owns a queue (outbox, consumer, saga) exposes its backlog. Most production incidents in this design show up there first.
- `/metrics` and the request log are part of the standard HTTP stack in `common`, so every service gets them without extra code.
- Alerts are not configured yet. The obvious ones:
  - any dead-lettered record
  - reconciliation anomalies above 0
  - outbox oldest age above a minute
  - consumer lag growing for 5 minutes
  - `PAYMENT_UNKNOWN` orders older than N minutes
  - 5xx rate above 1%
- Logs are on stdout only. Collecting them (Loki, ELK) belongs to deployment (Stage 8).
