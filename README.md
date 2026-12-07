# resale-market

A small backend for a second-hand marketplace where **every item is unique**: once an item is sold, nobody else can buy it. It is a learning and portfolio project that demonstrates production backend patterns in Scala: Kafka, PostgreSQL, a transactional outbox, an orchestrated saga, idempotent consumers, observability and load testing.

The central invariant: **a listing can be sold at most once**, even under heavy concurrent checkout attempts.

Design decisions are recorded as ADRs in [`docs/adr`](docs/adr).

## Status

| Stage | What exists |
| --- | --- |
| 0. Skeleton | multi-module build, Docker Compose infrastructure, `/health` and `/ready` on every service, CI |
| 1. Listings | listings CRUD, keyset pagination, reserve / release / mark-sold that can sell a listing at most once and are idempotent per order ([ADR 0002](docs/adr/0002-preventing-double-selling.md)) |
| 2. Outbox and Kafka | every listing change writes an event to an outbox table in the same transaction; a background relay publishes it to `listing-events` in a Kafka transaction, keeping per-listing order even with several relays ([ADR 0003](docs/adr/0003-transactional-outbox-with-polling-relay.md)) |
| 3. Checkout saga | asynchronous `POST /checkout` (`202`), an orchestrated saga in Orders (reserve, charge, sell or compensate) that never compensates an unknown payment outcome and resumes after crashes; payments-mock with configurable failures ([ADR 0004](docs/adr/0004-checkout-saga.md)) |
| 3a. Demo UI | one static page served by Orders, with Buy, Sell and "What can go wrong" tabs: a flash sale, a declined payment and a provider outage, each checked against what should happen ([ADR 0005](docs/adr/0005-minimal-demo-ui.md)) |
| 4. Consumers and failure handling | an idempotent Kafka consumer in `common` (dedup by `eventId`, retries, DLQ with metadata); Listings builds a local order view from `order-events` and a reconciliation job releases reservations whose order failed, only on positive evidence ([ADR 0006](docs/adr/0006-delivery-semantics.md)) |
| 5. Feed | follows and per-user feeds in DynamoDB, built by fan-out on write from `listing-events`; idempotent through deterministic item keys, paginated, TTL-bounded ([ADR 0007](docs/adr/0007-feed-on-dynamodb.md)) |
| 6. Observability | JSON logs carrying the correlation id across HTTP and Kafka; Prometheus metrics on `/metrics` (HTTP, outbox backlog, consumer lag and outcomes, saga, reconciliation, JVM); Prometheus and Grafana in Compose with a committed dashboard ([ADR 0008](docs/adr/0008-observability.md)) |
| 7. Load testing | Gatling simulation (browse, sell, flash sale with polling) that checks the invariant itself; the bottleneck found and fixed: status polling starved the saga of database connections, so background work got its own pool, and Orders accepts more connections ([load-testing.md](docs/load-testing.md), [ADR 0009](docs/adr/0009-load-testing-and-connection-bulkheads.md)) |
| 8. Containers, Kubernetes, CI/CD | an image per service (JRE, non-root, heap sized from the memory limit); Kustomize manifests for kind with probes, resource limits, ConfigMaps and Secrets and graceful shutdown; Orders runs two replicas and its saga hands in-flight orders over on shutdown; CI deploys every commit to kind, smoke-tests it and publishes images to GHCR from `main` ([ADR 0010](docs/adr/0010-containers-kubernetes-and-ci.md)) |


## Demo UI

With the infrastructure and all four services running (see [Run locally](#run-locally)), open http://localhost:8082/demo.

Three tabs, one role or situation each. Buyer and seller are different people (Bob and Alice), each with an id kept in the browser.

**Buy** (you are Bob): items for sale with Buy and Follow; **My orders** shows each checkout's progress (held → payment → yours) in plain words, polled from `202 Accepted` to the final status; **My feed** shows what followed sellers list and sell (built by the Feed service from `listing-events`).

![Buy tab: one order paying, one confirmed, and the feed of a followed seller](docs/img/demo-buy.png)

**Sell** (you are Alice): list an item, see what buyers are doing with your listings (on sale, a buyer is paying, sold), change the price of an item still on sale.

![Sell tab: listings on sale, reserved while a buyer pays, and sold](docs/img/demo-sell.png)

**What can go wrong**: one-click scenarios, each stating what should happen and checking it:
- *Flash sale*: N buyers check out one item at the same moment; exactly one gets it. `http://localhost:8082/demo#flash=30` runs one on load.
- *Payment declined*: the order is `CANCELLED` and the item is back on sale.
- *Payment provider down*: the order waits in `PAYMENT_UNKNOWN` with the item held; once the provider is back, the order settles from its real answer.
- A switch for the payment provider (reliable, declines, slow, down).

![Flash sale: 40 buyers, 1 sold, 39 told it's gone](docs/img/demo-flash-sale.png)

It is one static HTML file with plain JavaScript, served by Orders and calling the same public APIs as any client ([ADR 0005](docs/adr/0005-minimal-demo-ui.md)). If the services are not on `localhost`, pass `?listings=<url>&payments=<url>&feed=<url>` and set `CORS_ALLOWED_ORIGINS` on Listings, payments-mock and Feed.

## Listings API

| Method and path | Purpose | Responses |
| --- | --- | --- |
| `POST /listings` | create (`sellerId`, `title`, `description`, `price`, `currency`) | `201` + `Location`, `400` |
| `GET /listings/{id}` | read | `200`, `404` |
| `GET /listings?sellerId=&status=&limit=&cursor=` | list newest first; pass `nextCursor` as `cursor` for the next page; `limit` 1–100, default 20 | `200`, `400` |
| `PATCH /listings/{id}` | change title, description, price or currency; only while `AVAILABLE` | `200`, `400`, `404`, `409` |
| `POST /listings/{id}/reserve` | internal: `{"orderId": …}`; returns the listing including `price` and `currency` | `200`, `404`, `409` |
| `POST /listings/{id}/release` | internal: only the reserving order can release | `200`, `404`, `409` |
| `POST /listings/{id}/mark-sold` | internal: only the reserving order can mark it sold | `200`, `404`, `409` |

The three internal commands are idempotent per `orderId`: repeating a call returns `200` and changes nothing. Errors are [RFC 9457 Problem Details](https://www.rfc-editor.org/rfc/rfc9457) (`application/problem+json`) with a stable `type`, for example `/problems/listing-not-available` with `currentStatus`.

Send `X-Correlation-Id` to tag a request; otherwise one is generated. It is returned in the response and copied into the events the request produces.

## Listing events

Topic `listing-events`, key = listing id (so one listing's events stay in order on one partition), value = the envelope:

```json
{"eventId": "…", "eventType": "ListingReserved", "schemaVersion": 1, "aggregateId": "<listingId>",
 "occurredAt": "…", "correlationId": "…", "payload": {"listingId": "…", "sellerId": "…", "orderId": "…", "price": 25.00, "currency": "EUR", "occurredAt": "…"}}
```

Event types: `ListingCreated`, `ListingUpdated`, `ListingReserved`, `ListingReleased`, `ListingSold`. Delivery is at least once, so consumers must deduplicate by `eventId`. They must also read with `isolation.level=read_committed`, because the relay publishes in Kafka transactions and aborted attempts must stay invisible.

Watch them in Kafka UI (http://localhost:8080) or with:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic listing-events --from-beginning --isolation-level read_committed --property print.key=true
```

Ready-made requests for IntelliJ's HTTP client are in [`http/listings.http`](http/listings.http).

## Order events in Listings, DLQ and reconciliation

Listings consumes `order-events` and keeps a local view of orders (`order_view`: order, listing, status). It never calls Orders. The consumer is the reusable idempotent consumer from `common` ([ADR 0006](docs/adr/0006-delivery-semantics.md)):

- Each event is applied at most once: its `eventId` goes into `processed_events` in the same transaction as the change, and the Kafka offset is committed afterwards.
- A record that cannot be decoded goes straight to `order-events.dlq`. One that keeps failing goes there after `CONSUMER_MAX_ATTEMPTS` attempts. The DLQ copy keeps the original record and adds headers with the original topic, partition, offset, error and attempt count. The partition then moves on.
- While the database is unreachable, the consumer waits and retries instead of dead-lettering.

A reconciliation job in Listings releases reservations left behind when a saga's compensation never arrived. Every `RECONCILIATION_INTERVAL` it checks listings `RESERVED` for longer than `RECONCILIATION_STUCK_AFTER`:

| Reserving order in the local view | Result |
| --- | --- |
| `CANCELLED` or `REJECTED` | released (a normal `ListingReleased` event follows) |
| `PENDING` or `PAYMENT_UNKNOWN` | kept, logged as in progress |
| `CONFIRMED`, or not in the view at all | kept, logged as an anomaly |

It never releases on missing data. A reservation whose order is unknown stays until someone looks at the anomaly.

## Orders API

| Method and path | Purpose | Responses |
| --- | --- | --- |
| `POST /checkout` | header `Idempotency-Key` (required), body `{"listingId", "buyerId"}`; creates a `PENDING` order and returns at once; the saga runs in the background | `202` + `Location`, `400`, `422` (key reused with a different body) |
| `GET /orders/{id}` | current `status`, `sagaStep`, `amount`, `currency`, `lastError` | `200`, `404` |
| `GET /demo` | the demo page (`/` redirects there) | `200` |

Statuses: `PENDING` → `CONFIRMED` (paid, listing sold), `CANCELLED` (payment failed; the listing is released), `REJECTED` (listing not available), or `PAYMENT_UNKNOWN` while the payment outcome cannot be determined; the order is re-checked until it can. The client never sends a price: the order takes the listing's price at reservation. Every status change is published to `order-events` (`OrderCreated`, `OrderPaymentUnknown`, `OrderConfirmed`, `OrderCancelled`, `OrderRejected`).

## payments-mock API

| Method and path | Purpose |
| --- | --- |
| `POST /payments` | header `Idempotency-Key`, body `{"amount", "currency"}`: `201` charged, `402` declined, `409` still processing, `422` key reused with a different body; a replay returns the stored outcome |
| `GET /payments/{idempotencyKey}` | `SUCCEEDED`, `FAILED`, `PROCESSING` or `NOT_FOUND` (`404`) |
| `GET` / `PUT /admin/behaviour` | read or change misbehaviour at runtime: `{"latencyMs", "failureRate", "timeoutRate", "timeoutCharges", "unavailable", "hangForMs"}` |

A "timeout" records the charge (or drops it when `timeoutCharges` is false) and holds the response for `hangForMs`, longer than Orders waits. `unavailable` answers `503` to every payments call.

## Feed API

| Method and path | Purpose | Responses |
| --- | --- | --- |
| `POST /users/{id}/follows/{sellerId}` | follow a seller (idempotent) | `204`, `400` (following yourself) |
| `DELETE /users/{id}/follows/{sellerId}` | unfollow (idempotent) | `204` |
| `GET /users/{id}/feed?limit=&cursor=` | newest first: `NEW_LISTING` and `SOLD` items from followed sellers; pass `nextCursor` as `cursor` for the next page; `limit` 1–100, default 20 | `200`, `400` |

Feed consumes `listing-events` and, on `ListingCreated` or `ListingSold`, writes one item per follower of the seller into DynamoDB (fan-out on write, [ADR 0007](docs/adr/0007-feed-on-dynamodb.md)):

- **Duplicates:** an item's key comes from the event (time and `eventId`), so a redelivered event overwrites its items instead of duplicating them.
- **Timing:** a new follower sees only what sellers publish after following, and an unfollow stops new items.
- **Expiry:** items expire after 30 days (DynamoDB TTL).
- **Tables:** `user-feed` (`userId`, `sk`) and `follows` (`sellerId`, `followerId`). Locally they are created on startup.

Requests for all four services are in [`http/`](http).

## Observability

With the services running and `docker compose up -d`, open Grafana at http://localhost:3000. The provisioned **resale-market** dashboard is the home page. Prometheus is at http://localhost:9090 and scrapes every service's `/metrics` every 5 s ([ADR 0008](docs/adr/0008-observability.md)).

![Grafana dashboard during a load run](docs/img/grafana-dashboard.png)

| Panel | Metric |
| --- | --- |
| request rate, 5xx, p99 latency per route | `http_server_request_duration_seconds` (route ids replaced by `{id}`) |
| outbox backlog and oldest unpublished event | `outbox_backlog_events`, `outbox_oldest_unpublished_age_seconds` |
| consumer lag; consumed records by outcome; dead-lettered | `consumer_lag_records`, `consumer_records_total{outcome}` |
| saga outcomes, open orders by status | `saga_status_changes_total`, `saga_open_orders` |
| reconciliation anomalies | `reconciliation_stuck_reservations{result="anomaly"}` |
| DB connection pool (active, pending, max) | `db_pool_connections{pool, state}` |

**Following one checkout across services.** Logs are JSON lines with the correlation id in `mdc.correlationId`. Send your own id, or take it from the `X-Correlation-Id` response header:

```bash
curl -X POST localhost:8082/checkout -H 'X-Correlation-Id: trace-42' -H "Idempotency-Key: $(uuidgen)" \
  -H 'Content-Type: application/json' -d '{"listingId": "…", "buyerId": "…"}'
```

The id travels with the saga's HTTP calls, in every Kafka event (in the envelope, and as the `X-Correlation-Id` record header), and through the consumers. With each service's output saved to a file, this prints the whole story:

```bash
cat listings.log orders.log payments.log feed.log | grep '"correlationId":"trace-42"' | jq -r '[.loggerName, .formattedMessage] | join("  ")'
```

The output looks like this:

```
orders                  POST /checkout -> 202 in 125 ms
saga                    Order 93bf…: RESERVE -> CHARGE, status PENDING
listings                POST /listings/{…}/reserve -> 200 in 67 ms
payments-mock           POST /payments -> 201 in 142 ms
saga                    Order 93bf…: CHARGE -> MARK_SOLD, status PENDING
listings                POST /listings/{…}/mark-sold -> 200 in 19 ms
saga                    Order 93bf…: MARK_SOLD -> DONE, status CONFIRMED
consumer-order-events   Applied OrderConfirmed … from order-events-4@61
consumer-listing-events Applied ListingSold … from listing-events-5@10
```

## Architecture

| Module | Responsibility | Storage | Port |
| --- | --- | --- | --- |
| `common` | shared infrastructure code: config, HTTP server, health/readiness, DB transactor, event envelope, outbox relay, idempotent consumer | — | — |
| `listings` | listings CRUD, reserve / release / mark-sold, listing events, local order view, reconciliation | PostgreSQL, schema `listings` | 8081 |
| `orders` | asynchronous checkout, saga orchestration, order events | PostgreSQL, schema `orders` | 8082 |
| `payments-mock` | fake payment provider | in-memory | 8083 |
| `feed` | per-user feeds built from events | DynamoDB | 8084 |

Stack: Scala 3, Cats Effect 3, http4s (Ember), Circe, doobie + HikariCP, Flyway, fs2-kafka, AWS SDK v2, pureconfig, log4cats + logback (JSON logs), munit + Testcontainers. See [ADR 0001](docs/adr/0001-stack-module-layout-and-database-per-service.md).

## Prerequisites

- JDK 17+
- sbt 1.x
- Docker (Docker Desktop on Windows/macOS), needed for local infrastructure and for integration tests

## Run locally

Start the infrastructure:

```bash
docker compose up -d
```

| Component | Address | Notes |
| --- | --- | --- |
| PostgreSQL 18 | `localhost:5432`, database `resale` | users `listings_svc` / `listings_pw`, `orders_svc` / `orders_pw` (local only) |
| Kafka 4.4 (KRaft) | `localhost:9092` | topics `listing-events`, `order-events` and their `.dlq` topics, 6 partitions each, created by `kafka-init`; auto-creation is off |
| Kafka UI | http://localhost:8080 | for inspecting topics |
| DynamoDB Local | http://localhost:8000 | in-memory |
| Prometheus | http://localhost:9090 | scrapes the services on the host (`host.docker.internal:8081–8084`) |
| Grafana | http://localhost:3000 | anonymous admin (local only); the resale-market dashboard is provisioned |

Start a service (each in its own terminal):

```bash
sbt listings/run
sbt orders/run
sbt payments-mock/run
sbt feed/run
```

To run everything in Kubernetes instead, see [Run in Kubernetes (kind)](#run-in-kubernetes-kind).

On Windows, several sbt processes in one directory clash over sbt's server lock. Instead, start them from one sbt shell: run `sbt`, then `listings/bgRun`, `orders/bgRun`, `payments-mock/bgRun`, `feed/bgRun`.

Check it:

```bash
curl localhost:8081/health   # {"status":"UP"}: the process is alive
curl localhost:8081/ready    # 200 when dependencies answer, 503 with details otherwise
```

Listings and Orders apply their Flyway migrations (`src/main/resources/db/migration/<schema>`) on startup, in the background with retries. `/ready` stays `503` until they finish, so the service can start before PostgreSQL is up.

Reset all local data (needed after changing `docker/postgres/init`, which runs only on an empty volume):

```bash
docker compose down -v
```

## Run in Kubernetes (kind)

Needs [kind](https://kind.sigs.k8s.io/) and `kubectl` besides Docker. Stop `docker compose` and any `sbt run` first: the cluster uses the same host ports.

```bash
k8s/deploy.sh          # creates the kind cluster, builds the images (sbt Docker/publishLocal), loads them and deploys
k8s/smoke-test.sh      # one purchase end to end: listing, checkout, saga, Kafka, feed
```

Then the services answer on the usual ports (the demo UI at http://localhost:8082/demo, Gatling's defaults work as they are). What runs in namespace `resale-market` ([`k8s/`](k8s), [ADR 0010](docs/adr/0010-containers-kubernetes-and-ci.md)):

| Workload | Replicas | Notes |
| --- | --- | --- |
| `listings`, `feed` | 1 | Deployment, NodePort 30081 / 30084 → host 8081 / 8084 |
| `orders` | 2 | Deployment with a PodDisruptionBudget; NodePort 30082 → host 8082 |
| `payments-mock` | 1 | `Recreate` strategy: payments live in memory, two instances would disagree |
| `postgres`, `kafka` | 1 | StatefulSets with volumes; the schemas and topics are created as in Compose (init script, `kafka-topics` Job) |
| `dynamodb` | 1 | DynamoDB Local, in memory |

Each service has a startup and a liveness probe on `/health`, and a readiness probe on `/ready`; requests and limits; non-root, read-only root filesystem. Connection settings come from a ConfigMap, database passwords from a Secret (local development values, generated by Kustomize). On a rolling update a pod first leaves the endpoints (`preStop` sleep), then drains HTTP and background work within `terminationGracePeriodSeconds`.

```bash
kubectl -n resale-market get pods
kubectl -n resale-market logs deployment/orders -f
kubectl -n resale-market rollout restart deployment/orders      # rolling restart, no lost orders (docs/load-testing.md)
kubectl -n resale-market exec -i postgres-0 -- psql -U postgres -d resale < gatling/verify-flash-sale.sql
kind delete cluster --name resale-market
```

Prometheus and Grafana are not deployed in the cluster; every pod still serves `/metrics`.

### Images

`sbt Docker/publishLocal` builds `ghcr.io/azhulinski/resale-market-<service>:dev` for all four services (sbt-native-packager). `IMAGE_REGISTRY` and `IMAGE_TAG` change the name. Images are based on `eclipse-temurin:17-jre`, run as user 1001, keep dependencies in their own layer, and size the heap at 75% of the container memory limit.

### Configuration

Each service reads `src/main/resources/application.conf`. Every setting can be overridden with an environment variable:

| Variable | Applies to | Meaning |
| --- | --- | --- |
| `HTTP_HOST`, `HTTP_PORT`, `HTTP_SHUTDOWN_TIMEOUT` | all | HTTP server bind address and graceful-shutdown drain time |
| `HTTP_MAX_CONNECTIONS` | all | open connections a service accepts (Orders 4096, others 1024) |
| `CORS_ALLOWED_ORIGINS` | all | comma-separated browser origins allowed to call the service; Listings, payments-mock and Feed allow the demo page (`http://localhost:8082`, `http://127.0.0.1:8082`) by default, empty turns CORS off |
| `DB_URL`, `DB_USER`, `DB_PASSWORD`, `DB_POOL_SIZE`, `DB_CONNECTION_TIMEOUT` | listings, orders | PostgreSQL connection (the schema is fixed per service) |
| `DB_BACKGROUND_POOL_SIZE` | orders | a separate pool for the saga and the outbox relay (default 10; 0 = share the API pool), so API traffic cannot starve them |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_DELIVERY_TIMEOUT` | listings, orders | Kafka connection; a publish attempt fails after the delivery timeout and is retried |
| `OUTBOX_RELAY_ID` | listings, orders | Kafka transactional id of the relay; must be unique per running instance (e.g. the pod name) |
| `OUTBOX_BATCH_SIZE`, `OUTBOX_POLL_INTERVAL`, `OUTBOX_RETENTION`, `OUTBOX_CLEANUP_INTERVAL` | listings, orders | relay batch size and idle poll interval; how long published rows are kept and how often they are deleted |
| `DYNAMODB_ENDPOINT` | feed | emulator URL; set it to an empty string to use real AWS |
| `DYNAMODB_CREATE_TABLES`, `FEED_TABLE`, `FOLLOWS_TABLE` | feed | create missing tables on startup (on locally; off in AWS, where tables come from infrastructure code) and the table names |
| `FEED_ITEM_TTL` | feed | how long feed items live (DynamoDB TTL), default `30d` |
| `AWS_REGION` | feed | AWS region |
| `LISTINGS_URL`, `PAYMENTS_URL` | orders | where the saga calls Listings and payments-mock |
| `SAGA_LEASE` | orders | how long a worker owns an order; a crashed worker's orders resume after it (must outlast one step with retries) |
| `SAGA_DRAIN_TIMEOUT` | orders | on shutdown, how long steps in flight may take to finish before they are cancelled (default `20s`) |
| `PAYMENTS_LATENCY`, `PAYMENTS_FAILURE_RATE`, `PAYMENTS_TIMEOUT_RATE`, `PAYMENTS_TIMEOUT_CHARGES` | payments-mock | initial misbehaviour (also changeable via `PUT /admin/behaviour`) |
| `CONSUMER_MAX_ATTEMPTS` | listings, feed | attempts before a failing record goes to the DLQ |
| `CONSUMER_RETENTION` | listings | how long processed event ids are kept for deduplication |
| `RECONCILIATION_INTERVAL`, `RECONCILIATION_STUCK_AFTER` | listings | how often stuck reservations are checked, and from what age a reservation counts as stuck |
| `LOG_LEVEL` | all | root log level (default `INFO`) |

## Tests

```bash
sbt test               # unit and integration tests; integration tests start containers via Testcontainers
sbt scalafmtAll        # format the code
sbt scalafmtCheckAll   # formatting check, as run in CI
```

Load test against a running system (all services up), results in `gatling/target/gatling/`; see [docs/load-testing.md](docs/load-testing.md):

```bash
sbt gatling/Gatling/test
docker compose exec -T postgres psql -U postgres -d resale < gatling/verify-flash-sale.sql   # invariant check
```

CI (GitHub Actions) on every push and pull request:
1. the formatting check and `sbt test`, compiled with `-Werror`;
2. images tagged with the commit SHA, deployed to a kind cluster and smoke-tested (`k8s/deploy.sh`, `k8s/smoke-test.sh`);
3. on `main` only, the images are pushed to GitHub Container Registry as `ghcr.io/azhulinski/resale-market-<service>:<sha>` and `:latest`.

## Deliberate simplifications

- **No authentication.** `sellerId` and `buyerId` come in requests, and internal endpoints (e.g. `reserve`) are unprotected. The project is about data consistency and messaging, not identity.
- **One PostgreSQL instance** with a schema and a database user per service. The database enforces isolation (each user is denied access to the other schema), but both services share one instance's capacity. See ADR 0001.
