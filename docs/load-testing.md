# Load testing

**The short version.** In a flash sale, buyers' status polling filled the one connection pool that the checkout saga also needed. The saga starved, buyers waited a median of 24–34 s for an answer, and the pile-up of waiting buyers hit the server's connection limit. Half of the checkouts were refused.

Two changes fixed it:
- a separate connection pool for the saga and the relay
- a higher connection limit for Orders

All checkouts are now admitted (in two of three runs; the third lost 1.3% to the OS backlog), and the median wait is 6–9 s. The sold-at-most-once invariant held in every run.

The decisions are in [ADR 0009](adr/0009-load-testing-and-connection-bulkheads.md).

## Setup

**Machine.** One laptop: Intel Core i7-8850H (6 cores, 12 threads), 32 GB RAM, Windows 11. It runs everything at once:
- the Gatling client
- the four services (JDK 17, started from their sbt classpaths)
- PostgreSQL, Kafka, DynamoDB Local, Prometheus and Grafana in Docker Desktop

The numbers show where the system breaks and what changes them. They are not production capacity.

**Load** (`gatling/`, `MarketplaceSimulation`, the defaults of `LoadConfig`). Three scenarios run in parallel for 60 s:

| Scenario | Load | Requests |
| --- | --- | --- |
| browse | 40 new users/s | list listings, the next page by cursor, one listing |
| sell | 5 new listings/s | `POST /listings` |
| flash sale | 2000 buyers within 10 s (200/s), starting at 15 s, all on the same 20 listings (100 buyers per item) | `POST /checkout`, then `GET /orders/{id}` every 250 ms until the order is final (group "checkout until final status") |

payments-mock runs with its defaults: 10% of charges declined, 5% time out. Every flash-sale listing therefore also exercises compensations and payment lookups.

**Run it:**

```bash
docker compose up -d
# start listings, orders, payments-mock and feed (see README), then:
sbt gatling/Gatling/test                                   # report: gatling/target/gatling/*/index.html
sbt -Dload.flashBuyers=4000 -Dload.flashRampSeconds=20 gatling/Gatling/test   # any LoadConfig value
docker compose exec -T postgres psql -U postgres -d resale < gatling/verify-flash-sale.sql
```

The Grafana dashboard (http://localhost:3000) shows the run live; the pool panel was added during this stage.

## Invariant

Every run, under every configuration below, ended with:

```
Flash sale: … checkouts on 20 listings; CANCELLED=…, CONFIRMED=20, REJECTED=…; 0 not final
INVARIANT OK: no listing has more than one CONFIRMED order; every sold listing went to its order
```

The SQL check across both schemas, run after the baseline (4,386 orders in the database by then) and again after the final run, found no violations either time:

```
                     violation                      | rows
----------------------------------------------------+------
 listings with more than one CONFIRMED order        |    0
 CONFIRMED orders whose listing is not SOLD to them |    0
 SOLD listings without a CONFIRMED order            |    0
```

## Baseline

The configuration at the start of the stage: Orders uses one pool of 10 connections for everything, and Ember's default of 1024 connections. Two runs were made; this is the second, and the first was worse on every flash-sale number.

| Request | Count | Errors | p50 ms | p95 ms | p99 ms | max ms | req/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All Requests | 47303 | 924 | 395 | 2177 | 4901 | 17243 | 750.8 |
| **checkout until final status** | 1076 | 0 | **24034** | 26650 | 27037 | 27319 | 17.1 |
| order status | 37803 | 0 | 457 | 1800 | 4540 | 6534 | 600.1 |
| create listing | 300 | 0 | 26 | 265 | 512 | 690 | 4.8 |
| list listings | 2400 | 0 | 14 | 109 | 243 | 808 | 38.1 |
| list listings, next page | 2400 | 0 | 11 | 90 | 206 | 641 | 38.1 |
| get listing | 2400 | 0 | 10 | 68 | 206 | 501 | 38.1 |
| **checkout** | 2000 | **924** | 1624 | 5096 | 12134 | 17243 | 31.8 |

- **46% of checkouts were refused** (`Connection refused`). One more failed with a 500 when Hikari timed out waiting for a connection.
- A buyer who got in waited **24 s** for the answer. That time is spent in the async saga, measured by the buyer's polling.
- Browsing was unaffected: Listings stayed at p50 10–14 ms.

## Finding the bottleneck

1. **Which service?** Prometheus during the flash sale showed:
   - In Orders, the two cheapest endpoints were the slowest: `/checkout` (one insert) and `GET /orders/{id}` (one primary-key select), both at p99 ≈ 10 s.
   - Listings' `reserve` stayed at p99 ≈ 0.25–0.5 s.
   - The saga made only about 16 status changes per second: 582 orders sat `PENDING`, and Orders' outbox backlog reached 495.
2. **Is it the database?** Sampling `pg_stat_activity` every second showed only short transactions (under 0.1 s; commits waiting on WAL fsync). Nothing held a connection for long on the database side.
3. **Connection pool gauges.** I added `db_pool_connections{pool, state}`, sampled from HikariCP every second, and ran again. Orders' pool was **10/10 active, with up to 10 threads waiting, for 35 s of the run**. Listings' pool never filled.
4. **Why the refusals?** Open orders peaked at **1020–1022**: one connection per waiting buyer, against Ember's limit of 1024. Past it, Ember stops accepting, the OS backlog fills, and new connections are refused. The two problems feed each other: slow answers, then more buyers waiting at once, then more connections.

## Experiments

One change at a time, the same load, all with the invariant OK:

| Orders configuration | Checkouts admitted | Time to final status p50 / p95 | Saga peak (status changes/s) | Result |
| --- | ---: | --- | ---: | --- |
| baseline: 1 pool of 10, 1024 connections | 1076 / 2000 | 24.0 s / 26.7 s | ~60 | |
| one pool of **30** | 1075 / 2000 | 19.0 s / 19.5 s | 68 | the pool filled again (30/30 active, 30 waiting): polling takes whatever it gets |
| **bulkhead**: API pool 10 + background pool 10 | 1122 / 2000 | **5.2 s** / 11.2 s | 110 | the saga no longer waits for pollers; refusals remain |
| bulkhead + **4096 connections** | **2000 / 2000** | 7.4 s / 14.1 s | 119 | no errors |
| … + API pool **20** | 1802 / 2000 | 12.0 s / 12.6 s | 120 | worse: more polling throughput, more CPU contention |
| bulkhead + 4096 + autocommit status reads | 2000 / 2000 | 8.7 s / 12.7 s | 113 | within noise of the run without it |
| **final defaults** (same as the row above, without overrides) | 1762 / 2000 | 6.2 s / 11.8 s | 124 | 238 refused at the OS listen backlog |

### Fix 1: separate connection pools (bulkhead)

The pollers were never going to stop asking for connections: about 1000 buyers polling every 250 ms want thousands of reads per second. The saga, the only thing that can end that polling by answering, waited in the same queue. Making the shared pool bigger gave the pollers more, not the saga (the pool-30 row).

`db.background-pool-size` now gives the saga worker and the outbox relay their own pool (`orders-background`, 10). The HTTP API keeps `orders-api` (10). The saga's throughput went from about 60 to 110–124 status changes/s, and the time to final status from 24 s to 5–9 s. That is with 20 connections in total instead of 30.

### Fix 2: connection capacity for a flash sale

`http.max-connections` is now configurable for every service, and Orders defaults to 4096. With polling clients, each waiting buyer holds a connection. Ember's connections are fibers, so 4096 idle ones are cheap. Refusals went from 46% to 0 in two of three runs.

## After

The final defaults, no environment overrides: background pool 10, API pool 10, 4096 connections, autocommit status reads.

| Request | Count | Errors | p50 ms | p95 ms | p99 ms | max ms | req/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All Requests | 18068 | 238 | 145 | 6943 | 7066 | 7306 | 301.1 |
| **checkout until final status** | 1762 | 0 | **6211** | 11836 | 12402 | 12599 | 29.4 |
| order status | 8568 | 0 | 638 | 6660 | 7019 | 7132 | 142.8 |
| create listing | 300 | 0 | 27 | 241 | 366 | 535 | 5.0 |
| list listings | 2400 | 0 | 13 | 132 | 237 | 557 | 40.0 |
| list listings, next page | 2400 | 0 | 10 | 119 | 217 | 666 | 40.0 |
| get listing | 2400 | 0 | 8 | 106 | 218 | 520 | 40.0 |
| **checkout** | 2000 | **238** | 6523 | 7086 | 7145 | 7306 | 33.3 |

**Before and after, flash sale** (two baseline runs, three runs of the fixed configuration):

| | Before | After |
| --- | --- | --- |
| checkouts admitted (of 2000) | 1074, 1076 | 2000, 2000, 1762 |
| time to final status p50 | 33.6 s, 24.0 s | 7.4 s, 8.7 s, 6.2 s |
| time to final status p99 | 34.7 s, 27.0 s | 15.3 s, 14.7 s, 12.4 s |
| status polls needed | 37,803 | 6,656 – 10,721 |
| saga peak | ~60 status changes/s | 113–124 status changes/s |
| sold-at-most-once | holds | holds |

Two caveats:
- **The checkout request is slower after the fix** (p50 1.6 s before, 6.5–8 s after). That is not a regression in the code. Before, half of the checkouts were refused, which kept the load low. Now every checkout is admitted, and its insert queues on the API pool behind the polls. What a buyer experiences is the time to a final answer, and that dropped by a factor of 3–4.
- **The remaining refusals** (0–1.3% across runs) are at the OS listen backlog, not the connection limit. fs2/Ember bind with the JDK default backlog of 50 and do not expose it. With the CPU saturated, the accept loop falls behind a burst of 200 new connections per second.

## What limits it now

A Java Flight Recorder profile of Orders, taken during the flash sale with the fixed configuration (25 s):

- **The machine was at 99% CPU.** Orders used about 29% of all cores, much of it the JIT compiler; its own code was a small share.
- **Orders' threads were blocked for 222 s in total waiting for PostgreSQL**: 8441 socket reads over 10 ms, p50 17 ms, p95 62 ms. PostgreSQL runs in Docker's VM on the same CPU-starved laptop.
- More connections therefore make things worse (the API-pool-20 row), and fewer round trips per poll do not show (the autocommit row). The bottleneck has moved from the application to the hardware it shares.

Next steps, in order of value:
1. **Poll less.** Return `Retry-After` on non-final orders so clients poll every second instead of every 250 ms, or push the result (SSE/WebSocket). Status polls are 80–95% of all flash-sale requests.
2. **Separate the hosts.** Put PostgreSQL and the load generator on their own machines, then measure again; only then are absolute numbers meaningful.
3. **Scale Orders horizontally.** Several instances share connection bursts behind a load balancer, which also removes the listen-backlog refusals. The saga's lease-based claiming already supports several workers (ADR 0004).

## Rolling restart of Orders in Kubernetes (Stage 8)

The system deployed to kind ([README](../README.md#run-in-kubernetes-kind), [ADR 0010](adr/0010-containers-kubernetes-and-ci.md)): Orders with two replicas, everything else with one, on the same laptop. During the flash sale, `kubectl rollout restart deployment/orders` replaced both pods one at a time (about 45 s). Load: 120 s of browsing and selling at the default rates, and 1500 buyers arriving over 60 s.

| Run | Flash sale | Requests | Failed | Checkouts admitted | Not final | Invariant |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 1 | 20 listings | 31,622 | 31 (Listings, see below) | 1500 / 1500 | 0 | OK |
| 2 | 20 listings | 18,054 | 0 | 1500 / 1500 | 0 | OK |
| 3 | 300 listings, payments with 1 s latency, 10% declined, 5% timing out | 26,234 | 0 | 1500 / 1500 | 0 | OK |

Run 3 keeps hundreds of charges in flight while the pods are replaced: 292 `CONFIRMED`, 41 `CANCELLED`, 1167 `REJECTED`.

After every run, `verify-flash-sale.sql` found no violation. That covers no double sale, no reservation left behind by a finished order, and no unfinished order:

```
 listings with more than one CONFIRMED order        |    0
 CONFIRMED orders whose listing is not SOLD to them |    0
 SOLD listings without a CONFIRMED order            |    0
 RESERVED listings whose order has finished         |    0
 orders not finished                                |    0
```

What made the restart clean:
- **No lost requests to Orders.** The `preStop` sleep takes the pod out of the Service before it stops listening, and `maxUnavailable: 0` keeps the other replica serving.
- **The saga drains.** In run 3, one terminating pod had a charge in flight. It finished 550 ms after the drain began and was saved as `CHARGE -> MARK_SOLD` with its lease released; the other replica continued the order. Before this stage the step would have been cancelled, and the order would have waited for its 30 s lease.

**The Listings errors in run 1.** 31 requests to Listings (0.1%) failed with `Premature close`. Listings was not restarted, and runs 2 and 3, with the same rollout, had none. The cause is not established. A likely suspect is Docker Desktop's port forwarding into kind with the CPU saturated.
