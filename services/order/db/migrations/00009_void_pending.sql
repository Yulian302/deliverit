-- +goose Up
-- Cancelled orders whose payment is still to be voided. Cancel sets it in the
-- same transaction as the status change; the payment worker (or, if Payment
-- was unreachable, the sweep) clears it once Void succeeded. Bookkeeping, not
-- a state: changing it bumps no version and writes no event.
ALTER TABLE orders ADD COLUMN void_pending boolean NOT NULL DEFAULT false;

-- The sweep's lookup, in its (updated_at, id) cursor order. Partial: only the
-- few orders waiting for a void are in it.
CREATE INDEX orders_void_pending_idx ON orders (updated_at, id) WHERE void_pending;

-- +goose Down
DROP INDEX orders_void_pending_idx;
ALTER TABLE orders DROP COLUMN void_pending;
