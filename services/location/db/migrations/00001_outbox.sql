-- +goose Up
-- Transactional outbox (SPEC §8.2): the table platform/outbox/pgoutbox
-- expects, identical to Order's. A state change and the event announcing
-- it are written in the same transaction, so there is never one without the
-- other. A relay publishes unsent rows to Kafka in id order and then sets
-- sent_at; if it crashes in between, the rows go out again (at-least-once).
--
-- Ordering rule for writers: a transaction that changes an aggregate must
-- UPDATE (or INSERT) the aggregate's row BEFORE inserting its outbox row.
-- The row lock then makes a second transaction on the same aggregate wait
-- until the first commits, so its outbox id is higher: id order is commit
-- order for each aggregate, and that is the order the relay publishes in.
CREATE TABLE outbox (
    id         bigserial   PRIMARY KEY,
    event_id   uuid        NOT NULL UNIQUE,   -- = Envelope.id
    topic      text        NOT NULL,
    key        text        NOT NULL,          -- Kafka key: the aggregate ID
    event_type text        NOT NULL,          -- `event-type` header
    payload    bytea             NOT NULL,    -- serialized Envelope
    headers    jsonb       NOT NULL DEFAULT '{}', -- trace context of the writing transaction
    created_at timestamptz NOT NULL DEFAULT now(),
    sent_at    timestamptz                     -- NULL until published
);
-- The relay only ever looks at unsent rows, in id order.
CREATE INDEX outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL;

-- +goose Down
DROP TABLE outbox;
