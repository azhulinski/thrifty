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

Orders, payments-mock and feed are still skeletons.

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
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \n  --topic listing-events --from-beginning --isolation-level read_committed --property print.key=true
```

Ready-made requests for IntelliJ's HTTP client are in [`http/listings.http`](http/listings.http).

## Architecture

| Module | Responsibility | Storage | Port |
| --- | --- | --- | --- |
| `common` | shared infrastructure code: config, HTTP server, health/readiness, DB transactor, event envelope, outbox relay | — | — |
| `listings` | listings CRUD, reserve / release / mark-sold, listing events | PostgreSQL, schema `listings` | 8081 |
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

Start a service (each in its own terminal):

```bash
sbt listings/run
sbt orders/run
sbt payments-mock/run
sbt feed/run
```

Check it:

```bash
curl localhost:8081/health   # {"status":"UP"}: the process is alive
curl localhost:8081/ready    # 200 when dependencies answer, 503 with details otherwise
```

Listings applies its Flyway migrations on startup, in the background with retries. `/ready` stays `503` until they finish, so the service can start before PostgreSQL is up.

Reset all local data (needed after changing `docker/postgres/init`, which runs only on an empty volume):

```bash
docker compose down -v
```

### Configuration

Each service reads `src/main/resources/application.conf`. Every setting can be overridden with an environment variable:

| Variable | Applies to | Meaning |
| --- | --- | --- |
| `HTTP_HOST`, `HTTP_PORT`, `HTTP_SHUTDOWN_TIMEOUT` | all | HTTP server bind address and graceful-shutdown drain time |
| `DB_URL`, `DB_USER`, `DB_PASSWORD`, `DB_POOL_SIZE`, `DB_CONNECTION_TIMEOUT` | listings, orders | PostgreSQL connection (the schema is fixed per service) |
| `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_DELIVERY_TIMEOUT` | listings | Kafka connection; a publish attempt fails after the delivery timeout and is retried |
| `OUTBOX_RELAY_ID` | listings | Kafka transactional id of the relay; must be unique per running instance (e.g. the pod name) |
| `OUTBOX_BATCH_SIZE`, `OUTBOX_POLL_INTERVAL`, `OUTBOX_RETENTION`, `OUTBOX_CLEANUP_INTERVAL` | listings | relay batch size and idle poll interval; how long published rows are kept and how often they are deleted |
| `DYNAMODB_ENDPOINT` | feed | emulator URL; set it to an empty string to use real AWS |
| `AWS_REGION` | feed | AWS region |
| `LOG_LEVEL` | all | root log level (default `INFO`) |

## Tests

```bash
sbt test               # unit and integration tests; integration tests start containers via Testcontainers
sbt scalafmtAll        # format the code
sbt scalafmtCheckAll   # formatting check, as run in CI
```

CI (GitHub Actions) runs the formatting check and `sbt test` on every push and pull request. CI compiles with `-Werror`.

## Deliberate simplifications

- **No authentication.** `sellerId` and `buyerId` come in requests, and internal endpoints (e.g. `reserve`) are unprotected. The project is about data consistency and messaging, not identity.
- **One PostgreSQL instance** with a schema and a database user per service. The database enforces isolation (each user is denied access to the other schema), but both services share one instance's capacity. See ADR 0001.
