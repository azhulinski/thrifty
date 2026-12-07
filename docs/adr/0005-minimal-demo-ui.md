# ADR 0005: A deliberately minimal demo UI

- Status: accepted
- Date: 2026-12-05

## Context

The project is a backend. Its interesting behaviour (one winner in a flash sale, compensation, `PAYMENT_UNKNOWN`) is hard to show to non-technical viewers with `curl`. A UI helps with that, but it must not turn the project into a frontend project or add a second toolchain to build, test and maintain.

## Options considered

| | Single static page, plain JS (chosen) | SPA (React/Vite) | Server-rendered pages (e.g. Scalatags + htmx) |
| --- | --- | --- | --- |
| Toolchain | none: one HTML file | npm, bundler, lockfile, its own CI step | Scala, plus a library not on the stack list |
| Uses the real public APIs | yes, from the browser | yes | no: a server layer in between hides the async API |
| Effort to keep working | low | dependency upgrades, build config | moderate |
| What it says about the author | "backend engineer who can demo" | a frontend skill the project is not about | — |

## Decision

- One file, `orders/src/main/resources/demo/index.html`, with plain JavaScript: no framework, no npm, no build step. Orders serves it at `GET /demo` (`/` redirects there). Orders is the natural host because buying is its API, and those calls are then same-origin.
- The page calls Listings and payments-mock directly. They allow the Orders origin with CORS (`http.cors-allowed-origins`, empty = CORS off, the default for Orders). The middleware sits in `common`'s `HttpServer`, outside error handling, so error responses carry CORS headers too. It exposes `Location` and `X-Correlation-Id`.
- The page uses exactly the public APIs a client would: `POST /checkout` returns `202`, then `GET /orders/{id}` is polled until a final status. Nothing demo-specific was added to the services.
- Views: listings with Buy, my orders (polled), a flash sale that lists a fresh item and fires N concurrent checkouts with live counters, and a payment-provider switch (reliable, declines, slow, down) that drives `PUT /admin/behaviour`, to show compensation and `PAYMENT_UNKNOWN`. `/demo#flash=30` starts a flash sale on load.

## Consequences

- No frontend tests beyond "the page is served" (`DemoRoutesSuite`) and the CORS tests. The behaviour it shows is covered by the backend tests. It was checked by driving the page in headless Edge: 40 buyers ended with 1 confirmed, 39 rejected, the listing `SOLD`; with the slow provider an order went `PENDING` → `PAYMENT_UNKNOWN` → `CONFIRMED`.
- Browser-side IDs (`sellerId`, `buyerId`) live in `localStorage`, consistent with "no authentication" (README).
- The admin endpoint of payments-mock is reachable from the browser. Acceptable for a local fake provider; a real one would never expose this.
- When the feed exists (Stage 5), the page gets a feed view in the same style, and nothing more.

## Update (2026-12-07): split by role

The first page put everything on one screen, for one anonymous user who both sold and bought. Viewers could not tell what to do first, or whose side of a purchase they were looking at.

**Options:**
- Seller and buyer side by side: shows both sides of a purchase at once, but makes a busier screen.
- A start screen with one page per role: the most obvious first step, but more clicks between roles.
- **Tabs, one role or situation each.**

**Decision:** tabs, chosen after trying a clickable throwaway version against the cluster.
- **Buy:** you are Bob, a buyer. Orders show progress in plain words, not saga step names.
- **Sell:** you are Alice, a seller. Listings say what buyers are doing with them.
- **What can go wrong:** the flash sale, a declined payment and a provider outage as one-click scenarios. Each states what should happen and checks the outcome.

The constraints above are unchanged: one plain-JS file, the same public APIs, and nothing demo-specific in the services. The scenarios put the payment provider back as it was when they finish.
