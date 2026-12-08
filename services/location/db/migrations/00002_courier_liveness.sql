-- +goose Up
-- The liveness Location last reported for each courier (SPEC §7.5): live
-- while GPS arrives, suspect after 30s without, lost after 90s. Only the
-- sweeper writes it, and each change that emits an event (courier.online /
-- courier.offline) writes the outbox row in the same transaction, after
-- updating this row (the outbox ordering rule).
CREATE TABLE courier_liveness (
    courier_id uuid        PRIMARY KEY,
    state      text        NOT NULL CHECK (state IN ('live', 'suspect', 'lost')),
    -- Events emitted for this courier so far = Envelope.aggregate_version of
    -- the latest one. Moves that emit nothing (to or from suspect) keep it.
    version    bigint      NOT NULL,
    last_seen  timestamptz NOT NULL,   -- the courier's last GPS, as of the latest change
    changed_at timestamptz NOT NULL
);
-- The sweep reads only couriers not yet lost.
CREATE INDEX courier_liveness_active_idx ON courier_liveness (courier_id) WHERE state <> 'lost';

-- +goose Down
DROP TABLE courier_liveness;
