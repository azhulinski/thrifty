# ADR 0002: Preventing double-selling

- Status: accepted
- Date: 2026-12-02

## Context

Every listing is unique. The central invariant is **a listing can be sold at most once**, even when many buyers check out the same listing at the same moment (a "flash sale"). A sale always goes through a reservation: `AVAILABLE → RESERVED(order) → SOLD(order)`, or back to `AVAILABLE` when the checkout fails. So the invariant reduces to: **at most one order can hold a reservation at a time, and only that order can sell or release it.**

Listings has several instances behind a load balancer, so in-process locks are useless. The coordination point has to be the database row.

The saga in Orders (Stage 3) calls `reserve`, `release` and `mark-sold` over HTTP with timeouts and retries. Every call can therefore arrive more than once, and each must be **idempotent per `orderId`**.

## Options considered

### 1. `SELECT … FOR UPDATE`, then decide in code, then `UPDATE`

Lock the row, read its state, apply the state machine in Scala, write the new state, commit.

- Correct, and the domain logic stays in one place.
- Every request holds a row lock across two round trips plus the application's decision time. In a flash sale 100 requests queue behind one lock, and each waits for the previous transaction's full round-trip time. Throughput on a hot row drops to roughly one transaction per network round trip.
- Long-held locks also widen the window for lock waits and pool exhaustion when the application is slow (GC pause, CPU starvation).

### 2. Optimistic locking with `version`

Read the row and its `version`, decide in code, then `UPDATE … WHERE id = ? AND version = ?`. On zero rows updated, re-read and retry.

- No lock is held while the application thinks.
- On a hot row almost every request loses at least once: read, failed update, re-read. That is three round trips for the 99 losers. Retries can also cascade if the row keeps changing.
- `version` changes on *any* modification, including a harmless edit, so unrelated writes cause spurious retries.

### 3. Atomic conditional update (compare-and-set on the state)

`UPDATE listings SET status = 'RESERVED', reserved_by_order = :order … WHERE id = :id AND status = 'AVAILABLE' RETURNING …`

- One statement and one round trip for the winner. PostgreSQL serialises concurrent updates of the row. Under `READ COMMITTED`, a waiting `UPDATE` re-checks its `WHERE` clause against the newly committed row version, so the losers see `status = 'RESERVED'` and update nothing.
- The row lock is held only for the duration of the statement and the commit, not while the application decides.
- Downside: the precondition lives in SQL, so it could drift from the domain state machine. A losing request also gets "0 rows" without knowing *why*.

## Decision

**Option 3, with the state machine as the single source of truth for both the SQL precondition and the classification of a miss.**

The pure state machine (`ListingStateMachine`) defines exactly one transition per command:

| Command | from | to |
| --- | --- | --- |
| `Reserve(o)` | `Available` | `Reserved(o)` |
| `Release(o)` | `Reserved(o)` | `Available` |
| `MarkSold(o)` | `Reserved(o)` | `Sold(o)` |

Every command runs the same steps:

1. **Compare-and-set:** `UPDATE … SET <to> WHERE id = ? AND status = <from.status> AND reserved_by_order IS NOT DISTINCT FROM <from.order> RETURNING *`. The `WHERE` clause is generated from `from`, so SQL and domain cannot disagree.
2. On a hit, return the updated listing (one round trip).
3. On a miss, re-read the row and call `decide(currentState, command)`:
   - the row is missing: `404`;
   - **current state equals `to`: idempotent success**, return the listing unchanged (no version bump);
   - current state equals `from`: the row changed between the two statements; go back to step 1 (bounded to 3 attempts);
   - anything else: a typed conflict (`NotAvailable` or `NotReservedByOrder`), returned as `409` Problem Details with `currentStatus`.

The idempotency rule follows directly from the table: **a command whose target state already holds succeeds without a change.** This gives:

- repeating `reserve(o)` while `Reserved(o)` succeeds; `reserve(o2)` gets `409`;
- repeating `mark-sold(o)` while `Sold(o)` succeeds;
- `release(o)` on `Available` succeeds, because after a release the listing no longer remembers which order held it. This is safe: it changes nothing. If another order has already re-reserved the listing, a late duplicate `release(o)` sees `Reserved(o2)` and gets `409`, so it can never release someone else's reservation.

### Defence in depth

- `CHECK ((status = 'AVAILABLE') = (reserved_by_order IS NULL))`: a reserved or sold row always names its order, and an available row never does. Even a buggy query cannot produce "sold to nobody".
- `SOLD` is terminal: no transition in the table leaves it (unit-tested).
- `PATCH` uses the same pattern (`… WHERE status = 'AVAILABLE'`), so the price cannot change while a checkout holds the reservation. Orders relies on this when it takes the price from the `reserve` response.

## Consequences

- **Throughput on a hot row:** the winner needs one statement. Each loser needs one `UPDATE` (blocked briefly on the row lock, then matching nothing) and one `SELECT` to classify the result. No lock is held across application code.
- **Correctness is tested where it matters:** an integration test runs 100 parallel `reserve` requests with different orders against real PostgreSQL (Testcontainers), 5 times. Exactly one gets `200` and 99 get `409`, the stored `reserved_by_order` is the winner, and `version` is 1. Idempotency and wrong-order cases have their own tests. The state machine has a table test covering every state × command.
- **`version` is still kept.** It is incremented on every real change and exposed in responses. Clients can use it to detect changes, and idempotent repeats can be shown not to write (the version stays the same).
- **Isolation level stays `READ COMMITTED`** (PostgreSQL default). Compare-and-set does not need `SERIALIZABLE`, so there are no serialization failures to retry.
- The bounded retry (step 3, "current state equals `from`") is needed only when the row flips back between two statements, for example released and then re-read. Running out of attempts is reported as a `500`, which should never happen in practice.

## Pagination (decided in the same stage)

`GET /listings` uses keyset pagination ordered by `(created_at DESC, id DESC)` with an opaque cursor: base64url of the last item's `created_at|id`. The query uses a row-value comparison `(created_at, id) < (:ts, :id)`, served by indexes on `(seller_id, created_at, id)`, `(status, created_at, id)` and `(created_at, id)`.

- `id` breaks ties: rows inserted in one transaction share `created_at` (`now()` is the transaction start time). The test inserts 25 such rows and checks that paging returns every listing exactly once.
- Offset pagination was rejected: cost grows with the offset, and rows inserted while paging cause duplicates or gaps.
- `limit` defaults to 20 and is capped at 100. The service fetches `limit + 1` rows to know whether another page exists without a `COUNT`.
