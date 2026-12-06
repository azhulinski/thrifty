# ADR 0009: Load testing with Gatling; separate connection pools for API and background work

- Status: accepted
- Date: 2026-12-06

## Context

Stage 7 asks for real numbers: a load test that includes a flash sale (many buyers, few listings), and at least one bottleneck found, fixed and measured again. The measurements and the investigation are in [`docs/load-testing.md`](../load-testing.md). This ADR records the decisions that came out of them.

## Decisions

### 1. Gatling in its own sbt module, on Scala 2.13

- `gatling/` holds one simulation with three scenarios: browsing, selling, and a flash sale whose buyers poll their order until it is final. Run it with `sbt gatling/Gatling/test` against a running system; every parameter is a `-Dload.*` property.
- Gatling's Scala DSL is published for Scala 2.13 only, so the module sets `scalaVersion := 2.13.18`. It does not depend on the service modules: it talks HTTP, as a client would. Its own `Test / test` is disabled, so `sbt test` does not try to run a load test.
- The run checks the invariant from the buyers' side: no listing has more than one `CONFIRMED` order, and every sold listing went to that order. It fails if violated. `gatling/verify-flash-sale.sql` checks the same across both schemas in the database.

### 2. Background work gets its own connection pool (bulkhead)

**Finding.** In a flash sale, about 1000 buyers poll `GET /orders/{id}` while the saga works through their orders. Orders had one pool (10) for everything. The pollers filled it: active 10/10, up to 10 threads waiting, for 35 s of the run. The saga, the only thing that can end the polling, queued behind them. A buyer waited **24 s** (p50) for a final status.

**Rejected: a bigger shared pool.** With 30 connections the pool filled just the same (30/30 active, 30 waiting). Polling demand grows with whatever capacity it is given. Time to final status only went from 24 s to 19 s.

**Decision.** `db.background-pool-size` (Orders: 10) gives the saga worker and the outbox relay their own Hikari pool (`orders-background`). The HTTP API keeps `orders-api` (10). Polling can now only slow other polling, never the work that answers it.
- Result: time to final status **5–9 s** (p50) instead of 24 s, and saga throughput up from 68 to 110–124 status changes/s, with 20 connections in total instead of 30.
- `0` keeps one shared pool. Listings has the same shape (consumer, relay and reconciliation against the API) and can switch when its API sees such load.

Both pools are visible as `db_pool_connections{pool, state}` on the dashboard. `active = max` with `pending > 0` is the signature of this problem.

### 3. Orders accepts up to 4096 connections

**Finding.** Ember accepts 1024 connections by default and leaves the rest in the OS backlog, which overflows into "connection refused". Each polling buyer holds a keep-alive connection. With 200 arrivals per second and answers taking seconds, open orders peaked at 1020–1022, the limit. **46% of checkouts were refused.**

**Decision.** `http.max-connections` is configurable for every service; Orders defaults to 4096. Idle Ember connections are cheap: a fiber and a socket, not a thread. All 2000 checkouts were admitted in two of three runs. The third run lost 1.3% to the OS listen backlog, discussed next.

**Not fixed: the listen backlog.** fs2/Ember bind with the JDK default backlog (50) and do not expose it. When the machine's CPU is saturated, the accept loop falls behind a burst and the OS refuses the overflow (0–1.3% of checkouts across runs). In production this is handled in front of the service: a load balancer absorbs connection bursts, and several instances share them.

### 4. Status reads in autocommit

`GET /orders/{id}` runs as a single statement in autocommit mode: one round trip instead of `BEGIN`/`SELECT`/`COMMIT`. On this machine the effect was within run-to-run noise, because the limit had moved to CPU (below). It stays because it is strictly less work for the most frequent request.

### What limits the system now

A JFR profile of Orders during the flash sale showed:
- The machine at **99% CPU**. The Gatling client, four JVMs, PostgreSQL, Kafka, Prometheus and Grafana share one 6-core laptop.
- Orders' threads blocked for 222 s in total in 25 s on PostgreSQL replies (8441 socket reads over 10 ms; p50 17 ms, p95 62 ms).
- Orders' own code used little CPU, much of it the JIT compiler.

More connections then only add contention: an API pool of 20 made things worse, at 12 s to final status and 198 refused connections. The next steps are not code tuning on this machine:
- run PostgreSQL and the load generator on separate hosts
- run several Orders instances
- reduce the polling itself, with a server-advised `Retry-After` on non-final orders, or push via SSE or WebSocket

## Consequences

- Each service with background work should ask whether its API can starve that work; the pool gauges make it measurable.
- Load-test numbers in this repository come from one laptop. They show where the system breaks and what moved the numbers, not production capacity.
- The invariant held in every run, under every configuration. That is the property that must never depend on tuning.
