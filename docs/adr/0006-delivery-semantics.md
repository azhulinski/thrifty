# ADR 0006: Delivery semantics: at-least-once everywhere, effectively-once effects

- Status: accepted
- Date: 2026-12-05

## Context

Every hop in the system can repeat a message: the outbox relay can republish a round (ADR 0003), Kafka redelivers what was not committed, the saga re-runs a step after a crash (ADR 0004), clients retry HTTP calls. Exactly-once delivery across a database and Kafka is not available. What we can get is **at-least-once delivery plus idempotent effects**: every repeat is recognised and has no further effect.

Stage 4 adds the first Kafka consumer: Listings builds a local view of orders from `order-events`. It also adds a reconciliation job that uses this view to release reservations a failed compensation left behind.

## Where each guarantee comes from

| Hop | Delivery | Why a repeat is harmless |
| --- | --- | --- |
| client → `POST /checkout` | at least once (client retries) | `Idempotency-Key` unique in `orders` |
| saga → Listings `reserve` / `release` / `mark-sold` | at least once (retries, lease takeover) | commands are idempotent per order id; `release` of a listing no longer held by the order is a no-op |
| saga → payment provider | at least once | provider `Idempotency-Key` = order id; a timeout is looked up, never re-sent blindly |
| state change → outbox | exactly once | same DB transaction as the change |
| outbox relay → Kafka | at least once | a crash between the Kafka commit and the DB commit republishes the round; the copies share `eventId` |
| Kafka → consumer | at least once | the offset is committed after the DB transaction |
| consumer → its database | effectively once | `eventId` in `processed_events`, in the same transaction as the effect |
| consumer → DLQ | at least once | written and acknowledged before the offset is committed; a DLQ may contain a copy twice |

## Decisions

### 1. The idempotent consumer (`common/consumer`)

For each record, in one transaction: `insert into processed_events (event_id) … on conflict do nothing`, and only if that inserted a row, the handler's change. Then the offset is committed (in batches, and on shutdown).

- **Concurrent duplicates** (the same event under two offsets, possibly on two partitions) are safe: the second insert waits for the first transaction and then finds the row. Tested with 20 parallel deliveries and with 100 events each published twice under unrelated keys.
- **Partitions are processed in parallel, records of one partition in order.** Keys are aggregate ids, so one aggregate's events are applied in order.
- Records are read as raw bytes, so a malformed record cannot fail inside the deserializer, where it would be hard to handle. Isolation is `read_committed` (the relay publishes in Kafka transactions).
- `processed_events` rows are deleted after `retention` (14 days). This must outlast any redelivery: resetting offsets further back than that would re-apply events. Kafka's own retention is 7 days.
- **Graceful shutdown**: on SIGTERM the consumer stops fetching, finishes in-flight records and commits their offsets. Tested with a commit interval longer than the test, so only the shutdown can have committed.

**Options considered.**

| | Dedup table by `eventId` (chosen) | Offsets stored in the DB, in the same transaction | Kafka exactly-once (read-process-write) |
| --- | --- | --- | --- |
| Duplicates from redelivery | caught | caught | caught |
| Duplicates from the *producer* (relay republish → new offsets, same `eventId`) | caught | **not caught**: different offsets look like different records | **not caught** |
| Effect in PostgreSQL | yes | yes | no: covers Kafka → Kafka only |
| Cost | one insert per record, a cleanup job | seek on every partition assignment, rebalance listener | — |

The relay is at-least-once by design, so deduplication has to be by event identity, not by position in the log.

### 2. Failure handling and the DLQ

A failed record is classified by what retrying can achieve:

| Kind | Examples | Handling |
| --- | --- | --- |
| Permanent | not JSON, envelope or payload does not decode, unsupported `schemaVersion` | to the DLQ at once |
| Infrastructure | database unreachable (connection errors, pool timeout) | retried with backoff **without limit**; never dead-lettered |
| Retryable | anything else (a bug, a deadlock, a constraint violation) | `max-attempts` with backoff, then to the DLQ |

- Dead-lettering a record because the database is down would push every record of the outage into the DLQ. Blocking the partition is the right outcome: nothing could be processed anyway, and the record is applied as soon as the database is back.
- A DLQ record keeps the original key, value and headers. It adds `dlq-original-topic`, `-partition`, `-offset`, `dlq-consumer-group`, `dlq-failure-kind`, `dlq-attempts` and `dlq-error`. The partition then moves on. Tested: a poison record between two valid ones, and a handler failing every time.
- Replaying from the DLQ is manual for now (Kafka UI shows the record with its headers). Because consumers deduplicate, replaying the whole DLQ is safe.

### 3. The local order view in Listings

`order_view` (order id, listing id, status, correlation id) is built only from `order-events`. Listings never calls Orders. The event is the contract: Listings has its own copy of the status enum.

- **Orders only move forward**: `PENDING` → `PAYMENT_UNKNOWN` → final. The upsert ignores an event that would lower the rank. Within a partition events arrive in order, so this is defence in depth against replays and future producers.
- Event types the view does not use are skipped. An unsupported schema version is a permanent failure, so it is visible in the DLQ, not silently ignored.

### 4. Reconciliation of stuck reservations

A periodic job in Listings (`interval` 1 min) scans listings `RESERVED` for longer than `stuck-after` (5 min, longer than a healthy checkout). It looks each order up in the view. **It acts only on positive evidence:**

| Reserving order in the view | Action |
| --- | --- |
| `CANCELLED` or `REJECTED` | release (the saga's compensation never arrived) |
| `PENDING` or `PAYMENT_UNKNOWN` | keep; logged and counted as in progress |
| `CONFIRMED` | keep; anomaly (should be impossible: an order is confirmed only after mark-sold) |
| missing | keep; anomaly (view lag or a lost event: "no data" is not "safe") |

- The release is the normal `Release(orderId)` command, so it is conditional on the listing still being reserved by that order. It writes `ListingReleased` to the outbox with the order's correlation id. If the saga or another instance released first, the command is a no-op and is not counted.
- Tested: each row of the table, reservations younger than `stuck-after`, paging past a batch full of permanent anomalies, four parallel runs releasing 20 listings exactly once, and the end-to-end path from a Kafka event to a released listing.
- Anomalies and in-progress cases are logged with the listing and order on every run, and reported per run. They become Prometheus metrics in Stage 6.

## Consequences

- "Exactly once" in this system always means "at least once, deduplicated". Every new consumer or endpoint has to say where its idempotency comes from.
- A database outage stalls consumption (lag grows) instead of losing or dead-lettering records. Lag is the signal to alert on.
- The DLQ needs an owner: something must alert on it and someone must replay or discard.
- `processed_events` grows with traffic until cleanup; the retention bounds how far back offsets may ever be reset.
- A stuck reservation with a missing order stays reserved until a human looks. That is deliberate: a wrong release could sell the item twice.
