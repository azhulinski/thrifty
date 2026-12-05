create table outbox (
    id             uuid primary key,
    seq            bigint generated always as identity unique,
    aggregate_id   uuid        not null,
    event_type     text        not null,
    schema_version int         not null,
    correlation_id text        not null,
    payload        jsonb       not null,
    created_at     timestamptz not null,
    published_at   timestamptz
);

create index outbox_unpublished_idx on outbox (seq) where published_at is null;
create index outbox_unpublished_aggregate_idx on outbox (aggregate_id, seq) where published_at is null;
create index outbox_published_at_idx on outbox (published_at) where published_at is not null;
