-- ids of applied order events (idempotent consumer), in the same transaction as the change
CREATE TABLE processed_events (
    event_id     uuid        PRIMARY KEY,
    event_type   text        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);

-- what Listings knows about orders, built from order-events only (Listings never calls Orders)
CREATE TABLE order_view (
    order_id       uuid        PRIMARY KEY,
    listing_id     uuid        NOT NULL,
    status         text        NOT NULL
        CHECK (status IN ('PENDING', 'PAYMENT_UNKNOWN', 'CONFIRMED', 'CANCELLED', 'REJECTED')),
    correlation_id text        NOT NULL,
    occurred_at    timestamptz NOT NULL,
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX order_view_listing_idx ON order_view (listing_id);

-- reconciliation scans reservations by age
CREATE INDEX listings_reserved_since_idx ON listings (updated_at, id) WHERE status = 'RESERVED';
