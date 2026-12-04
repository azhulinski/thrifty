# ADR 0003: Transactional outbox with a polling relay

- Status: accepted
- Date: 2026-12-03

## Context

Every change to a listing must produce a Kafka event: Feed builds timelines from them, and Listings will later react to order events in the same way. Writing to PostgreSQL and then to Kafka inside the request handler is a **dual write**. If the process crashes between the two, or Kafka is down, the database and the event stream disagree for good, and no retry can tell which side is right.

Requirements:

- An event exists **if and only if** its change committed.
- Changes keep committing while Kafka is unavailable; events catch up later.
- Events of one listing reach consumers **in the order the changes happened** (key = `listingId`, so one partition per listing).
- Delivery is at least once. Consumers deduplicate by `eventId` (Stage 4).
- Orders reuses the mechanism in Stage 3.

The common part of every option: the change and an `outbox` row with the event go in **one database transaction**. The options differ in how rows get from the table to Kafka.

## Options considered

### 1. Polling relay (chosen)

A background fiber in the service repeatedly selects unpublished rows, publishes them and marks them published.

- No extra infrastructure; it runs in the service and is tested with the service.
- The table is the queue, so it is easy to inspect, replay (`published_at = null`) and monitor (count of unpublished rows = lag).
- Adds polling load on the database (one cheap index scan every `poll-interval` while idle) and up to `poll-interval` latency (200 ms by default).
- Ordering and "two relays, one row" have to be handled in our code (see below).

### 2. Change data capture (Debezium reading the WAL)

Debezium tails PostgreSQL's write-ahead log through a logical replication slot and turns outbox inserts into Kafka records (outbox event router).

- Lowest latency, no polling queries, and ordering follows the WAL commit order for free.
- Needs a Kafka Connect cluster, `wal_level=logical`, a replication user and slot management. **A stopped connector keeps its slot, and PostgreSQL retains WAL for it until the disk fills**: a classic production incident.
- Harder to run and test locally, and its failure modes (connector restarts, snapshot modes, offset storage) are outside the service.
- Worth it when many tables or services need streaming, or latency must be in milliseconds. Neither applies here.

### 3. `LISTEN/NOTIFY` to wake the relay

Not an alternative by itself, because notifications are lost while nobody listens. It is a latency optimisation on top of option 1 and can be added later if 200 ms matters.

## Decision

**Option 1.** The relay lives in `common` (`OutboxRelay`, `Outbox`) and takes the table, topic and relay id as configuration.

### Table

`outbox(id uuid primary key, seq bigint identity, aggregate_id, event_type, schema_version, correlation_id, payload jsonb, created_at, published_at)`. The envelope fields are columns, `payload` holds only the event data, and `id` is the `eventId`. A partial index on `seq WHERE published_at IS NULL` keeps the polling query cheap however large the history grows.

`seq` gives the publishing order. For one listing, `seq` order equals commit order because the service inserts the outbox row **after** updating the listing row in the same transaction. The listing's row lock serialises its transactions, so a later change cannot take a smaller `seq` and commit earlier.

Events: `ListingCreated`, `ListingUpdated` (a PATCH, so "every change" holds), `ListingReserved` (with price), `ListingReleased`, `ListingSold`. Idempotent repeats change nothing and write no event. `correlationId` comes from the `X-Correlation-Id` request header (validated) or is generated per request.

### One relay round

In **one database transaction and one Kafka transaction**:

1. `SELECT … WHERE published_at IS NULL ORDER BY seq LIMIT n FOR UPDATE SKIP LOCKED`
2. Drop rows that would overtake an earlier event of the same listing (next section).
3. Publish the remaining rows as one Kafka transaction, key = `aggregate_id`, value = the envelope JSON.
4. `UPDATE … SET published_at = now()` and commit.

Row locks are held until Kafka commits, so a parallel relay skips these rows and never publishes them as well. Any failure rolls back both sides and the round is retried with jittered backoff. A crash after the Kafka commit and before the database commit republishes the whole round: **at-least-once**, which is why consumers are idempotent.

### Per-key order with several relays

`SKIP LOCKED` alone breaks ordering. Relay A locks event 1 of listing X, relay B skips it and locks event 2, and B may publish first. So after locking a batch, a relay reads the unpublished `(aggregate_id, seq)` pairs of the listings in its batch. A plain read also sees rows locked by other relays. The relay publishes a row only if no earlier unpublished row of the same listing is outside its batch. The relay holding the globally oldest unpublished row can always publish it, so the relays never deadlock.

### Why Kafka transactions, not just the idempotent producer

The first version used an idempotent producer (`acks=all`). The failure test (Kafka frozen with `docker pause` during a round, then resumed) produced `ListingReserved` **before** `ListingCreated` on the topic. When the broker stalls, the first record's batch expires while a later record of the same round can still be written. The round fails and is retried, but the topic already contains the later event first. The idempotent producer removes duplicate retries of one send; it gives no ordering guarantee once a send has failed.

With a transactional producer, a failed round is aborted and is **invisible to `read_committed` consumers**, and a retried round appears whole. Costs:

- **Every consumer must use `isolation.level=read_committed`** (Stage 4 helper and tests do).
- Each relay instance needs a **stable `transactional.id`, unique among running instances** (`OUTBOX_RELAY_ID`, e.g. the pod name). Stable, so that a restarted relay aborts its predecessor's open transaction at once. Otherwise that transaction would block `read_committed` consumers on that partition until `transaction.timeout.ms`.
- Two extra broker round trips per round (begin/commit markers), amortised over the batch.
- After any failure the relay discards its producer and creates a new one, because a producer whose transaction timed out may be unusable.

### Cleanup

A second fiber deletes rows published more than `retention` ago (7 days, in chunks of 10 000) every `cleanup-interval`. The retention period leaves time to replay recent events by resetting `published_at`.

## Consequences

- No dual write: the change and its event commit or fail together. Tested: with Kafka paused, `POST` and `reserve` still return success, the rows wait unpublished, and both events appear in order once Kafka resumes.
- Ordering per listing holds with several relays. Tested: two relays drain 400 rows over 20 listings concurrently; every row appears exactly once and each listing's events are in order.
- **Throughput:** relays parallelise only across listings. A batch dominated by one listing serialises them, and that is the price of ordering. One relay with batches of 100 is far beyond this project's load; Stage 7 measures it.
- A relay round keeps database row locks for up to the Kafka delivery timeout (30 s) while Kafka is down. Only outbox rows are locked; the listing rows are not, so requests are unaffected.
- Latency from commit to Kafka is up to `poll-interval` when idle, plus one Kafka transaction.
- Lag is observable as the number of unpublished rows (a metric in Stage 6).
- Duplicates remain possible (crash between Kafka commit and DB commit), so `eventId` deduplication in consumers is mandatory, not optional.
