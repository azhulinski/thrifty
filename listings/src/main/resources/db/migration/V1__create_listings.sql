CREATE TABLE listings (
    id                uuid          PRIMARY KEY,
    seller_id         uuid          NOT NULL,
    title             text          NOT NULL CHECK (length(title) BETWEEN 1 AND 200),
    description       text          NOT NULL CHECK (length(description) <= 5000),
    price             numeric(12,2) NOT NULL CHECK (price > 0),
    currency          text          NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    status            text          NOT NULL CHECK (status IN ('AVAILABLE', 'RESERVED', 'SOLD')),
    reserved_by_order uuid,
    version           bigint        NOT NULL DEFAULT 0,
    created_at        timestamptz   NOT NULL DEFAULT now(),
    updated_at        timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT reservation_matches_status CHECK ((status = 'AVAILABLE') = (reserved_by_order IS NULL))
);

CREATE INDEX listings_seller_created_idx ON listings (seller_id, created_at DESC, id DESC);
CREATE INDEX listings_status_created_idx ON listings (status, created_at DESC, id DESC);
CREATE INDEX listings_created_idx        ON listings (created_at DESC, id DESC);
