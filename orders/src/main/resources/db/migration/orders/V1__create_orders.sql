CREATE TABLE orders (
    id              uuid          PRIMARY KEY,
    idempotency_key text          NOT NULL UNIQUE CHECK (length(idempotency_key) BETWEEN 1 AND 200),
    listing_id      uuid          NOT NULL,
    buyer_id        uuid          NOT NULL,
    amount          numeric(12,2) CHECK (amount > 0),
    currency        text          CHECK (currency ~ '^[A-Z]{3}$'),
    status          text          NOT NULL
        CHECK (status IN ('PENDING', 'PAYMENT_UNKNOWN', 'CONFIRMED', 'CANCELLED', 'REJECTED')),
    saga_step       text          NOT NULL
        CHECK (saga_step IN ('RESERVE', 'CHARGE', 'CHECK_PAYMENT', 'MARK_SOLD', 'RELEASE', 'DONE')),
    attempts        int           NOT NULL DEFAULT 0,
    next_attempt_at timestamptz   NOT NULL DEFAULT now(),
    locked_until    timestamptz,
    last_error      text,
    correlation_id  text          NOT NULL,
    version         bigint        NOT NULL DEFAULT 0,
    created_at      timestamptz   NOT NULL DEFAULT now(),
    updated_at      timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT price_complete CHECK ((amount IS NULL) = (currency IS NULL)),
    CONSTRAINT confirmed_has_price CHECK (status <> 'CONFIRMED' OR amount IS NOT NULL)
);

-- the saga worker's queue: unfinished orders by due time
CREATE INDEX orders_saga_due_idx ON orders (next_attempt_at) WHERE saga_step <> 'DONE';
