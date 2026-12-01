# ADR 0001: Stack, module layout and database-per-service on one PostgreSQL

- Status: accepted
- Date: 2026-12-01

## Context

resale-market is a portfolio project built to show production backend patterns in Scala: concurrency control, a transactional outbox, a saga, idempotent consumers and observability. Before writing any domain code we need to choose:

1. the library stack,
2. how the code is split into modules,
3. how services own their data while still running on a laptop.

## 1. Stack: Typelevel or Pekko

### Options

| | Typelevel (Cats Effect, http4s, fs2-kafka, doobie) | Pekko (Pekko HTTP, Streams, Connectors Kafka) |
| --- | --- | --- |
| Effects and concurrency | `IO`, fibers, `Resource`; cancellation and resource safety are built into the runtime | actors and `Future`; lifecycles are handled by hand or with `CoordinatedShutdown` |
| Kafka | fs2-kafka: a stream of records, explicit offset commits | Alpakka/Pekko Connectors Kafka: mature, actor-based |
| Database | doobie: SQL as values, transactions as values | no first-class option; usually Slick or plain JDBC |
| Testability | pure values, easy to compose and run in munit-cats-effect | TestKit; more ceremony |
| Familiarity in Scala job listings | common in Typelevel-based shops | common where Akka was used before the licence change |

### Decision

Use the **Typelevel stack** with **concrete `IO`** and service traits, not tagless final.

- `Resource` makes graceful shutdown (stop HTTP, drain, close pools, commit offsets) a matter of how resources are composed, not of hand-written shutdown hooks. Several tasks are graded on that.
- doobie's `ConnectionIO` makes "business change and outbox row in one transaction" visible in the types: both are `ConnectionIO` values composed before `transact`.
- Concrete `IO` keeps the code readable. Tagless final adds abstraction that this project would not use (there is only one effect type).

Rewriting one service in Pekko is listed as an optional comparison.

### Version choices

| Choice | Why |
| --- | --- |
| Scala 3.10.1 (latest stable) | libraries compiled with older Scala 3 versions work on newer compilers; picking the newest avoids TASTy-version surprises |
| sbt 1.13.x rather than sbt 2.x | sbt 2 is released, but sbt 1 still has the widest plugin and IDE support (Gatling, native-packager, IntelliJ import) |
| JDK 17 | already installed on the author's machine and supported by every library used; nothing in the plan needs JDK 21 features |
| doobie 1.0.0-RC12 | the 0.13.x line targets Cats Effect 2; the 1.0 RCs are the Cats Effect 3 line in practical use everywhere |
| Compiler flags set by hand (`-Wunused:all`, `-Wvalue-discard`, …) instead of the sbt-tpolecat plugin | five flags do not justify a plugin; `-Werror` only in CI (`CI` env var) so that local iteration is not blocked by an unused import |
| logback's built-in `JsonEncoder` | structured JSON logs without adding logstash-logback-encoder |

## 2. Module layout

```
common          shared: config loading, HTTP server + health/readiness, DB transactor, (later) event envelope, outbox relay, consumer helper
listings        listings CRUD, reserve / release / mark-sold, local view of orders
orders          asynchronous checkout, saga orchestration
payments-mock   fake payment provider
feed            DynamoDB read model
```

- One sbt module per deployable service, plus `common`. Each service has its own `Main`, `application.conf` and, later, its own Docker image.
- Services depend on `common` only, never on each other. Communication between services goes through HTTP and Kafka contracts, not shared classes. This keeps the "separate services" claim honest even in a mono-repo.
- `common` is for infrastructure code. Domain types stay in the service that owns them. Event payloads that another service consumes will be decoded by the consumer from JSON into its own types (tolerant reader), not shared as case classes.
- Services also depend on `common`'s test code (`test->test`), so test helpers (e.g. Testcontainers setup) exist once.

Ports: listings 8081, orders 8082, payments-mock 8083, feed 8084.

## 3. Database-per-service on one PostgreSQL instance

### Options

1. **One database, shared schema.** Simplest, but any service can read or join another service's tables. This erodes service boundaries without anyone noticing.
2. **One PostgreSQL container per service.** Strongest isolation and closest to production, but more containers and memory on a laptop and in CI, for no extra learning value.
3. **One instance, one schema per service, one login role per service.** Each role owns its schema and has no rights on the other one.

### Decision

Option 3. `docker/postgres/init/01-schemas-and-users.sql`:

- creates roles `listings_svc` and `orders_svc`, each owning its schema (`listings`, `orders`), so Flyway, running as that role, can manage it;
- revokes default rights on `public` and on the database from `PUBLIC`, and grants only `CONNECT`;
- sets each role's `search_path` to its own schema.

Isolation is enforced by PostgreSQL, not by convention. `PostgresIsolationSuite` mounts **the same init script** into a Testcontainers Postgres. It checks that each user can work in its own schema and gets `42501 insufficient_privilege` on the other schema and on `public`.

### Consequences

- Cross-service reads are impossible at the database level. Listings has to learn about orders from `order-events` (Stage 4), which is the architecture we want.
- Cross-schema transactions are impossible as well. The saga and the outbox exist precisely because there is no shared transaction.
- One instance is a shared failure and capacity domain: a noisy service can slow the other one down. In production each service would get its own instance or cluster. Moving there only changes the connection URL.
- The init script runs only when the data volume is first created. Changing it requires `docker compose down -v`. Service tables are created by each service's Flyway migrations (from Stage 1), never by the init script.
- Local passwords (`listings_pw`, `orders_pw`) live in the init script and `application.conf` defaults. Deployments override them through `DB_USER` and `DB_PASSWORD`.

## Other Stage 0 decisions

- **Liveness and readiness are different things.** `/health` never touches dependencies, so a database outage does not make Kubernetes restart healthy pods in a loop. `/ready` checks each dependency in parallel with a 2 s timeout and returns `503` with per-dependency detail.
- **Readiness uses `timeoutAndForget`.** JDBC connection acquisition in Hikari is blocking and cannot be cancelled, so `IO.timeout` waited for it: `/ready` took 30 s (Hikari's default connection timeout) with Postgres down. With `timeoutAndForget` the answer goes out on time and the stuck probe finishes in the background. Hikari's `connectionTimeout` is also lowered to 5 s (configurable), so ordinary requests fail fast too. A regression test uses a probe that cannot be cancelled.
- **Services start without their dependencies** (Hikari `initializationFailTimeout = -1`). They report "not ready" instead of crash-looping, which makes startup order in Compose and Kubernetes irrelevant.
- **Kafka topics are created explicitly** by the `kafka-init` container with 6 partitions. `auto.create.topics.enable=false`, because a typo in a topic name should fail, not silently create a topic. The partition count limits consumer parallelism and cannot be changed later without breaking per-key ordering.
- **DynamoDB endpoint:** set means local emulator with dummy `test`/`test` credentials; unset or blank means real AWS with the default credential chain. Blank counts as unset because a HOCON default cannot be removed through an environment variable.
- **Readiness checks only what a service actually uses today.** Kafka checks are added in Stage 2, when the outbox relay starts producing.
