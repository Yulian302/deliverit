-- +goose Up
-- Payments, one per order (mock PSP).
--
-- order_id is the primary key because it is the idempotency key (SPEC §8.1):
-- Authorize inserts with ON CONFLICT DO NOTHING, so concurrent or repeated
-- calls for one order can never create a second payment, and they all get the
-- one that exists. A void that arrives before any authorization inserts a
-- VOIDED row (amount 0) for the same reason: a late Authorize then finds it.

CREATE TABLE payments (
    order_id       uuid        PRIMARY KEY,
    id             uuid        NOT NULL UNIQUE, -- UUIDv7, set by the app
    -- The Payment state machine (SPEC §5). Transitions are conditional
    -- UPDATEs (WHERE status = <expected>), never blind writes.
    status         text        NOT NULL CHECK (status IN ('AUTHORIZED', 'CAPTURED', 'VOIDED', 'FAILED')),
    amount_minor   bigint      NOT NULL CHECK (amount_minor >= 0),
    currency       text        NOT NULL,
    decline_reason text        NOT NULL DEFAULT '',
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE payments;
