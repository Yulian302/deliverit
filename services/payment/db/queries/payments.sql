-- name: InsertPayment :execrows
-- 0 rows: the order already has a payment (read it with GetPayment).
-- Timestamps come from the caller, so the payment it returns is exactly the
-- one stored (a repeat, read back from here, must be identical).
INSERT INTO payments (order_id, id, status, amount_minor, currency, decline_reason, created_at, updated_at)
VALUES (@order_id, @id, @status, @amount_minor, @currency, @decline_reason, @created_at, @updated_at)
ON CONFLICT (order_id) DO NOTHING;

-- name: GetPayment :one
SELECT * FROM payments WHERE order_id = @order_id;

-- name: SetStatus :one
-- Conditional transition: no row when the payment isn't in status @from.
UPDATE payments SET status = @to_status, updated_at = now()
WHERE order_id = @order_id AND status = @from_status
RETURNING *;
