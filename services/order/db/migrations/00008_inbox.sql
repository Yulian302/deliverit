-- +goose Up
-- The inbox tables of platform/inbox (copied verbatim from platform/inbox/schema.sql,
-- checked by TestInboxMigrationMatchesPlatformSchema). Order consumes its own
-- orders.events (the payment worker, group order-payment).
-- Inbox tables (SPEC §8.1, §8.2). Every service that consumes events with
-- platform/consumer copies this file verbatim into one of its migrations;
-- platform/inbox runs its queries against these tables.
--
-- `consumer` is the consumer group, so several consumers in one database
-- keep separate books.

-- One row per event a consumer has applied: a redelivered event (same
-- Envelope.id) finds its row and is skipped.
CREATE TABLE processed_messages (
    consumer     text        NOT NULL,
    message_id   uuid        NOT NULL,   -- = Envelope.id
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, message_id)
);

-- The last aggregate version each consumer applied. The next event must be
-- exactly last + 1: lower is a duplicate, higher is a gap.
CREATE TABLE aggregate_versions (
    consumer     text        NOT NULL,
    aggregate_id text        NOT NULL,   -- = Envelope.aggregate_id (the Kafka key)
    last_version bigint      NOT NULL,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, aggregate_id)
);

-- +goose Down
DROP TABLE aggregate_versions;
DROP TABLE processed_messages;
