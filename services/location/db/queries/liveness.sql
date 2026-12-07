-- Queries for courier liveness. `make gen` turns each named query into a
-- type-safe Go method in internal/liveness/dbgen (sqlc). Never edit dbgen.

-- name: States :many
SELECT courier_id, state FROM courier_liveness WHERE courier_id = ANY(@ids::uuid[]);

-- name: Active :many
-- Every courier the sweep watches: not yet lost.
SELECT courier_id, state FROM courier_liveness WHERE state <> 'lost';

-- name: Insert :execrows
-- A courier's first row. 0 rows if someone inserted it first.
INSERT INTO courier_liveness (courier_id, state, version, last_seen, changed_at)
VALUES (@courier_id, @state, @version, @last_seen, @changed_at)
ON CONFLICT (courier_id) DO NOTHING;

-- name: Move :one
-- Moves a courier only if it is still in from_state (pgx.ErrNoRows if not),
-- adding bump (0 or 1) to its version; returns the new version.
UPDATE courier_liveness
SET state = @to_state, version = version + @bump::bigint, last_seen = @last_seen, changed_at = @changed_at
WHERE courier_id = @courier_id AND state = @from_state
RETURNING version;
