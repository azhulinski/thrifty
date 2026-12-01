# resale-market

A small backend for a second-hand marketplace where **every item is unique**: once an item is sold, nobody else can buy it. It is a learning and portfolio project that demonstrates production backend patterns in Scala: Kafka, PostgreSQL, a transactional outbox, an orchestrated saga, idempotent consumers, observability and load testing.

The central invariant: **a listing can be sold at most once**, even under heavy concurrent checkout attempts.

Design decisions are recorded as ADRs in [`docs/adr`](docs/adr).

## Status

Stage 0 (project skeleton and local infrastructure) is done. Every service starts, exposes `GET /health` and `GET /ready`, and has no domain endpoints yet.

## Architecture

| Module | Responsibility | Storage | Port |
| --- | --- | --- | --- |
| `common` | shared infrastructure code: config, HTTP server, health/readiness, DB transactor | — | — |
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

Reset all local data (needed after changing `docker/postgres/init`, which runs only on an empty volume):

```bash
docker compose down -v
```

### Configuration

Each service reads `src/main/resources/application.conf`. Every setting can be overridden with an environment variable:

| Variable | Applies to | Meaning |
| --- | --- | --- |
| `HTTP_HOST`, `HTTP_PORT`, `HTTP_SHUTDOWN_TIMEOUT` | all | HTTP server bind address and graceful-shutdown drain time |
| `DB_URL`, `DB_USER`, `DB_PASSWORD`, `DB_POOL_SIZE`, `DB_CONNECTION_TIMEOUT` | listings, orders | PostgreSQL connection |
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
