-- Queries for the transactional outbox. `make gen` turns each named query
-- into a type-safe Go method in internal/outbox/dbgen (sqlc). Never edit dbgen.

-- name: InsertOutbox :exec
INSERT INTO outbox (event_id, topic, key, event_type, payload, headers)
VALUES (@event_id, @topic, @key, @event_type, @payload, @headers);

-- name: FetchUnsent :many
-- The oldest unsent rows, locked for this transaction. SKIP LOCKED is a
-- second safety net next to the relay's advisory lock: a row being sent by
-- someone else is skipped, never sent twice at the same time.
SELECT id, topic, key, event_type, payload, headers
FROM outbox
WHERE sent_at IS NULL
ORDER BY id
LIMIT @lim::int
FOR UPDATE SKIP LOCKED;

-- name: MarkSent :exec
UPDATE outbox SET sent_at = now() WHERE id = ANY(@ids::bigint[]);

-- name: TryRelayLock :one
-- Session-level advisory lock: held until unlocked or the connection ends,
-- so a relay that dies (or loses its connection) frees it automatically.
SELECT pg_try_advisory_lock(@key::bigint) AS locked;

-- name: ReleaseRelayLock :exec
SELECT pg_advisory_unlock(@key::bigint);
