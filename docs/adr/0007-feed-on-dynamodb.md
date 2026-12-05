# ADR 0007: Feed on DynamoDB: fan-out on write, key design, big sellers

- Status: accepted
- Date: 2026-12-05

## Context

Followers of a seller should see the seller's new listings and sales. The feed is a read model: it is built from `listing-events` and never written by clients. It is read far more often than it changes, always by one user at a time, newest first, in pages. That shape fits a key-value store with sorted keys, and DynamoDB is on the stack list for exactly this kind of model.

## Decisions

### 1. Fan-out on write

| | Fan-out on write (chosen) | Fan-out on read |
| --- | --- | --- |
| Reading a feed | one Query on the user's partition | query every followed seller, merge, sort, paginate across sources |
| Writing an event | one item per follower | one item, or nothing beyond the listing itself |
| Read latency | constant, independent of how many sellers one follows | grows with the number of followed sellers |
| Cost driver | followers × events (writes) | feed views × followed sellers (reads) |
| Following someone new | their *future* items only | their history appears at once |
| Pagination | a cursor over one sort key | a cursor that encodes a position in N sources |

Feeds are read much more often than sellers publish, and most sellers have few followers. Fan-out on write keeps reading trivial and makes pagination a single cursor. The cost is extra writes, and the big-seller problem below.

Unfollowing stops new items; items already written stay until their TTL. A new follower gets only the items published after following. Both are acceptable for a feed, and both are stated in the README.

### 2. Tables and keys

**`user-feed`**
- Partition key `userId`; sort key `sk` = `<UTC time, fixed width, microseconds>#<eventId>`.
- A feed page is `Query userId = :u, ScanIndexForward = false, Limit = n + 1`. The extra item tells whether another page exists, so the last page never comes back empty.
- The cursor is base64 of the last item's `sk`, used as `ExclusiveStartKey`. That is the same key DynamoDB would return as `LastEvaluatedKey`. A cursor that does not decode to a valid sort key is a `400`, and it can only point into the requesting user's partition, because the partition comes from the URL.
- The time is formatted with a fixed width on purpose. `Instant.toString` drops trailing zeros, and as text `…:00Z` sorts after `…:00.5Z`. A unit test shows the difference.
- `expiresAt` (epoch seconds, event time + 30 days) is the TTL attribute. DynamoDB deletes expired items for free, which bounds each user's partition.

**`follows`**
- Partition key `sellerId`; sort key `followerId`. The hot path is fan-out: "all followers of seller X", which is a Query on one partition, paged.
- "Who do I follow" would need a GSI (`followerId`, `sellerId`). No endpoint needs it yet, so it is not built.
- Follows live in DynamoDB rather than PostgreSQL: the Feed service then owns one store, and a follow and a feed write never need to be atomic together.

Both tables are on-demand capacity (`PAY_PER_REQUEST`). Locally the service creates missing tables on startup (`DYNAMODB_CREATE_TABLES`). In AWS they come from infrastructure code (Stage 8), and `/ready` checks that both exist.

### 3. Idempotency without a processed-events table

Every attribute of a feed item, including its key, is derived from the event: `userId` from the follower, `sk` from the event time and `eventId`, `expiresAt` from the event time. Writing the same event again is a `PutItem` with the same key and the same content: an overwrite, not a duplicate. Tested by delivering one event three times between others.

- No conditional writes are needed, and `BatchWriteItem` (25 items per call, which cannot be conditional) can be used.
- Items DynamoDB reports as unprocessed (throttling) are retried a few times. If some remain, the event fails and the consumer retries the whole fan-out, which is safe for the same reason.
- This needed the consumer in `common` to be split (ADR 0006): `EventConsumer` (Kafka, retries, DLQ, offsets) takes any idempotent `apply`. The PostgreSQL dedup table is now one way to make it idempotent, and deterministic keys are another.
- DynamoDB throttling, 5xx and network errors count as infrastructure failures: the consumer waits and retries without limit, instead of dead-lettering events while DynamoDB is unavailable.

`ListingSold` gained a `title` field so a sale can show what was sold. The field is additive, so `schemaVersion` stays 1 and the feed treats `title` as optional for events published before.

### 4. Sellers with very many followers

With fan-out on write, an event from a seller with N followers costs about N/25 `BatchWriteItem` calls. The consumer pages followers (1000 per Query), writes up to 4 batches in parallel, and only then commits the offset. Consequences and the planned answers:

| Problem | Effect today | When it matters, do this |
| --- | --- | --- |
| A big seller's event takes long | its partition of `listing-events` waits; other partitions continue | fan out asynchronously: the consumer writes "fan-out jobs" in follower ranges to a work topic, processed in parallel by many consumers |
| Write cost grows with followers | N writes per event | **hybrid**: sellers above a threshold are not fanned out; their recent items are read at feed time and merged in (fan-out on read for the few, on write for the many) |
| Hot partition on `follows` for one seller | Query on one partition | shard the seller's partition (`sellerId#shard`) when follower counts are large |
| A crash in the middle of a fan-out | the whole event is redone; overwrites are harmless | progress checkpoints per follower page, if redoing becomes expensive |

None of this is built: there are no big sellers here. The design makes the switch local, though. The hybrid only changes the projection and the feed read, not the API or the key design.

## Consequences

- Reading a feed is one Query, at any number of followed sellers.
- Feeds are eventually consistent: an item appears after the relay and the consumer have run, usually within a second or two.
- Feed items are copies (title, price at the time). A listing edited later is not updated in feeds. A `ListingUpdated` fan-out could do it, but it is not needed for "new listings and sales".
- Tests run against DynamoDB Local in Testcontainers:
  - a followed seller's listing reaches the follower and nobody else
  - a duplicate event creates no extra item
  - fan-out reaches 60 followers across follower pages and write batches
  - pagination returns no gaps and no repeats
  - follow and unfollow are idempotent
  - skipped event types, an unsupported schema version, and bad cursors are handled
