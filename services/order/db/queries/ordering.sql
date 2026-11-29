-- Queries for placing and reading orders. `make gen` turns each named query
-- into a type-safe Go method in internal/ordering/dbgen (sqlc). Never edit dbgen.

-- name: InsertIdempotencyKey :execrows
-- 1 row: this request owns the key. 0 rows: the key exists (if another
-- transaction was inserting it, Postgres waited for that one to finish).
INSERT INTO idempotency_keys (scope, key, request_hash)
VALUES (@scope, @key, @request_hash)
ON CONFLICT (scope, key) DO NOTHING;

-- name: GetIdempotencyKey :one
SELECT request_hash, response FROM idempotency_keys WHERE scope = @scope AND key = @key;

-- name: SetIdempotencyResponse :exec
UPDATE idempotency_keys SET response = @response WHERE scope = @scope AND key = @key;

-- name: GetRestaurantLocation :one
SELECT lat, lng FROM restaurants WHERE id = @id;

-- name: GetMenuItemsByIDs :many
SELECT id, restaurant_id, name, price_minor, available
FROM menu_items
WHERE id = ANY(@ids::uuid[]);

-- name: InsertOrder :exec
INSERT INTO orders (id, customer_id, restaurant_id, status, total_minor, currency,
                    delivery_lat, delivery_lng, delivery_address, version, created_at, updated_at)
VALUES (@id, @customer_id, @restaurant_id, @status, @total_minor, @currency,
        @delivery_lat, @delivery_lng, @delivery_address, 1, @created_at, @created_at);

-- name: InsertOrderItem :exec
INSERT INTO order_items (order_id, line_no, menu_item_id, name, unit_price_minor, quantity)
VALUES (@order_id, @line_no, @menu_item_id, @name, @unit_price_minor, @quantity);

-- name: GetOrder :one
SELECT id, customer_id, restaurant_id, status, total_minor, currency,
       delivery_lat, delivery_lng, delivery_address, version, created_at
FROM orders WHERE id = @id;

-- name: GetOrderItems :many
SELECT menu_item_id, name, unit_price_minor, quantity
FROM order_items WHERE order_id = @order_id ORDER BY line_no;

-- name: SetLocalStatementTimeout :exec
-- Changes statement_timeout for the rest of the current transaction only
-- (is_local = true). Used around the idempotency key insert, which may wait
-- for a concurrent duplicate's transaction.
SELECT set_config('statement_timeout', @ms::text, true);

-- name: TransitionFromPending :one
-- The payment step's transitions (SPEC §8.4): conditional on the order still
-- being PENDING_PAYMENT, so of a racing worker and sweep only one applies.
-- No row: the order already left PENDING_PAYMENT.
UPDATE orders SET status = @to_status, version = version + 1, updated_at = now()
WHERE id = @id AND status = 'PENDING_PAYMENT'
RETURNING version, updated_at;

-- name: NextPendingPayment :one
-- The oldest order still waiting for payment that was created before
-- @before and comes after the cursor (@after_created_at, @after_id) in
-- (created_at, id) order, locked for the rest of the transaction. The cursor
-- lets one sweep round visit each pending order once, even those it leaves
-- pending. SKIP LOCKED: orders another sweep is working on are skipped, so
-- sweeps share the work.
SELECT id, total_minor, currency, created_at FROM orders
WHERE status = 'PENDING_PAYMENT' AND created_at < @before
  AND (created_at, id) > (@after_created_at::timestamptz, @after_id::uuid)
ORDER BY created_at, id
LIMIT 1
FOR UPDATE SKIP LOCKED;

-- name: GetOrderStatus :one
SELECT status, version FROM orders WHERE id = @id;

-- name: CancelOrder :one
-- A customer's cancel (SPEC §5): conditional on the order being the
-- customer's and in one of @from_statuses. It marks the payment for voiding.
-- No row: missing, someone else's, or not cancellable (GetOrderOwner tells).
UPDATE orders
SET status = 'CANCELLED', void_pending = true, version = version + 1, updated_at = now()
WHERE id = @id AND customer_id = @customer_id AND status = ANY(@from_statuses::text[])
RETURNING version, updated_at;

-- name: GetOrderOwner :one
SELECT status, customer_id FROM orders WHERE id = @id;

-- name: NextPendingVoid :one
-- The oldest cancelled order whose payment still needs voiding, changed
-- before @before and after the cursor (@after_updated_at, @after_id), locked
-- for the rest of the transaction; SKIP LOCKED as in NextPendingPayment.
SELECT id, updated_at FROM orders
WHERE void_pending AND updated_at < @before
  AND (updated_at, id) > (@after_updated_at::timestamptz, @after_id::uuid)
ORDER BY updated_at, id
LIMIT 1
FOR UPDATE SKIP LOCKED;

-- name: ClearVoidPending :exec
-- The payment was voided. updated_at is left alone: no state changed.
UPDATE orders SET void_pending = false WHERE id = @id;
