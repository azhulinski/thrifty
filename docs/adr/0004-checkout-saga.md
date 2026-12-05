# ADR 0004: Asynchronous checkout as an orchestrated saga

- Status: accepted
- Date: 2026-12-05

## Context

A checkout touches three services that cannot share a transaction: Listings (reserve, then sell or release), the payment provider (charge), and Orders (the order itself). Any call can be slow, fail, or fail **ambiguously**: a timed-out charge may or may not have taken the customer's money. The outcome must still be consistent: a paid order has a sold listing, an unpaid one releases it, and a listing is sold at most once (ADR 0002).

## Decisions

### 1. Asynchronous checkout

`POST /checkout` only inserts a `PENDING` order (and its `OrderCreated` outbox row) and returns `202 Accepted` with `Location: /orders/{id}`. A background worker runs the saga; the client polls `GET /orders/{id}`.

- The request never waits for the payment provider: its latency and outages do not hold HTTP connections or threads, and a flash sale of N buyers is N cheap inserts.
- The saga survives restarts, because its state is in the database and not on a request's stack.
- Cost: clients must poll (or later subscribe to `order-events`), and "accepted" is not "bought".

**Idempotency:** `Idempotency-Key` is required, with a unique constraint on `orders.idempotency_key`. The insert uses `ON CONFLICT DO NOTHING`. A conflicting insert waits for the other transaction to commit, so the existing order is always visible afterwards. The same key with the same body returns the existing order; with a different body it returns `422`. Tested with 5 concurrent requests on one key: one order and one charge.

### 2. Orchestration, not choreography

| | Orchestration (chosen) | Choreography |
| --- | --- | --- |
| Flow | Orders calls Listings and payments step by step | each service reacts to the previous one's event |
| Where the logic lives | one pure function, `Saga.decide(order, outcome)` | spread over three services' consumers |
| Ambiguous payment outcome | handled in one place, with a lookup before any compensation | every reacting service needs its own "unknown" handling |
| Coupling | Orders knows the other APIs | services know each other's events |
| Testing | a table test of every step × outcome, plus end-to-end tests | needs the whole event flow running |

The flow is short and strictly sequential, and the hard part (unknown payment outcomes) needs one owner. Events are still published for every status change (outbox, `order-events`) so other services can react, but they do not drive the checkout.

### 3. The saga

The persisted state is `orders.status` (what the client sees) and `orders.saga_step` (the next action). Every step is idempotent per order id: reserve, mark-sold and release are idempotent in Listings, and the charge is keyed by the order id at the provider. So **re-running a step is always safe**, and recovery is simply "run the current step again".

| Step | Outcome | Next status / step |
| --- | --- | --- |
| `RESERVE` | reserved (returns price and currency, stored on the order) | `PENDING` / `CHARGE` |
| | listing reserved by someone else, sold or missing | `REJECTED` / done |
| | Listings failing, 5 attempts | `CANCELLED` / `RELEASE` (a reservation may exist) |
| `CHARGE` | charged | `MARK_SOLD` |
| | declined | `CANCELLED` / `RELEASE` |
| | timeout, error, anything else | `CHECK_PAYMENT` (never re-charge blindly) |
| `CHECK_PAYMENT` | `SUCCEEDED` | `MARK_SOLD` |
| | `FAILED` or `NOT_FOUND` | `CANCELLED` / `RELEASE` |
| | unreachable, error, `PROCESSING` | `PAYMENT_UNKNOWN` / `CHECK_PAYMENT`, retried with backoff **forever** |
| `MARK_SOLD` | sold | `CONFIRMED` / done |
| `RELEASE` | released, or not held by this order | done (status stays `CANCELLED`) |

Transient failures keep the step and retry with jittered exponential backoff (`retry-initial` to `retry-max`). HTTP calls to Listings and the payment lookup are also retried a few times inside one step. The charge `POST` is sent once per step: when in doubt, the saga looks the payment up.

**The client never sends the amount.** The saga takes `price` and `currency` from the `reserve` response. While the listing is `RESERVED` its price cannot change (`PATCH` is only allowed while `AVAILABLE`), so the charged amount is the reserved price.

### 4. Unknown payment outcomes

**Never compensate while the outcome is unknown.** Releasing the listing after a charge that did go through would leave the customer charged with no item, and the item available to someone else. So a timeout always leads to a lookup by idempotency key. Only an explicit answer (`SUCCEEDED`, `FAILED`, `NOT_FOUND`) decides. Anything else keeps the order `PAYMENT_UNKNOWN`, the reservation held, and the lookup retried with backoff until the provider answers. Tested: provider down for several re-checks, the order stays `PAYMENT_UNKNOWN` with the listing `RESERVED`, then ends `CONFIRMED` once the provider is back.

`NOT_FOUND` is conclusive only if the provider registers a key **on receipt**. An early version of the mock recorded a charge only when it finished. The happy-path test with a slow provider then cancelled an order whose charge succeeded a moment later. The provider (mock) now records `PROCESSING` on receipt: a lookup during processing says `PROCESSING` (treated as unknown), and a concurrent retry gets `409`. This is the contract real providers offer for idempotency keys. A regression test covers a charge slower than the saga's timeout. With a provider that cannot promise this, `NOT_FOUND` would need a grace period longer than the provider's maximum processing time before it counts.

### 5. What if a compensation fails

- `CANCELLED` is set **when the decision is made** (payment declined or definitely not taken), before the listing is released. The client sees the final answer at once. The release is cleanup, retried with backoff until Listings accepts it.
- If Listings stays down, the listing stays `RESERVED` by a cancelled order: unsellable but not oversold. Stage 4 adds a reconciliation job in Listings that releases reservations whose order the local view shows as `CANCELLED` or `REJECTED`. That is why `CANCELLED` is set early: the safety net needs positive evidence.
- `CONFIRMED`, in contrast, is set only **after** `mark-sold` succeeds. Until then the order is `PENDING` or `PAYMENT_UNKNOWN`, and the listing stays reserved by this order, so nobody else can buy it.
- A `409` on `mark-sold` (reservation gone) should be impossible, because only this order can release its reservation. It is retried and logged, never turned into a cancellation, since money was taken.

### 6. Workers, leases and crashes

A worker claims due orders with `UPDATE … SET locked_until = now() + lease WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED)` and runs each as far as it can. Each save checks `version` and renews the lease. The status change and its outbox event go in the same transaction, so each status change produces exactly one event. Tested: every scenario checks the exact event list.

- No row lock is held during HTTP calls. Several Orders instances share the work.
- A crashed worker's orders resume when its lease expires (30 s by default; it must outlast one step with its retries). The new worker re-runs the current step, which is idempotent. Tested: a worker killed after the provider recorded the charge but before the order was saved. A second worker re-sends the charge with the same key, the provider replays the result, and the order ends `CONFIRMED` with one payment.
- A worker that loses its lease (too slow) finds its save rejected by the version check and drops the result. The step's effects are idempotent, so nothing is lost or doubled.

## Consequences

- Checkout latency is one insert; final status takes as long as the saga (about one provider round trip when healthy).
- An order can stay `PAYMENT_UNKNOWN` for as long as the provider is unreachable. This is deliberate and visible (status, `lastError`, and a metric in Stage 6).
- Correctness depends on idempotency everywhere: Listings commands per order id, the provider per key, checkout per `Idempotency-Key`, consumers per `eventId` (Stage 4).
- Tests run the real Listings and payments-mock over HTTP in-process (Orders depends on their code in test scope only).
- Migrations of each service live in `db/migration/<schema>`, so several services on one test classpath do not mix their Flyway scripts.
