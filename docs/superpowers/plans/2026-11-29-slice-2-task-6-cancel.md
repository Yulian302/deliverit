# Slice 2, Task 6 — Customer Cancel, Void on Cancel, and the Slice 2 Demos

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A customer can cancel their order while it is `PENDING_PAYMENT` or `AWAITING_RESTAURANT`. The cancel is immediate (Order's own database only), and the order's payment is always voided afterwards, even if Payment is down at the time. The README gains the slice 2 demos.

**Architecture:** `POST /v1/orders/{id}/cancel` (Gateway) → `OrderService.CancelOrder` → one transaction: a conditional `UPDATE … SET status = 'CANCELLED', void_pending = true WHERE status = ANY(cancellable) AND customer_id = caller` that bumps the version, plus an `order.cancelled` outbox row. The payment worker (group `order-payment`) handles `order.cancelled` by calling `Void` and clearing `void_pending` in the inbox transaction. An unknown outcome leaves the flag set, and the sweep's new void pass retries it each round. Every cancel voids, even with no payment yet: the void leaves a tombstone, so an Authorize that is still in flight (or one that committed at the PSP but timed out for us) can never leave money reserved.

**Spec:** §5 (customer cancels only in `PENDING_PAYMENT` or `AWAITING_RESTAURANT`; `CANCELLED (void auth)`), §6 (`order.cancelled` on `orders.events`), §8.4 (conditional transitions), §8.5 (void only on cancellation), §10 (`POST /v1/orders/{id}/cancel (Idempotency-Key)`), §14 (demos).

## Decisions (author, 2026-11-29)

- **Natural idempotency.** Cancel has one outcome, so nothing is stored for the key. The `Idempotency-Key` header is **required** (validated like `POST /v1/orders`) for API consistency, but the server uses only the order state: cancelling an already `CANCELLED` order returns it with `Idempotent-Replayed: true` and writes no second event.
- **Void is asynchronous** (outbox → worker, sweep as a backstop), not done inside the request.
- **Demos** are README sections, no extra scripts.

## Rules

- Only the order's customer may cancel (role `customer`; any other role → `PERMISSION_DENIED`). Someone else's order or a missing order → `NOT_FOUND`, as with `GetOrder`.
- `PENDING_PAYMENT` / `AWAITING_RESTAURANT` → `CANCELLED`, `version + 1`, `void_pending = true`, `order.cancelled` (`OrderCancelled{order_id, reason: "customer_cancelled"}`), all in one transaction, the outbox row after the update.
- Already `CANCELLED` → the order, `replayed = true`, nothing written.
- Any other state → `FAILED_PRECONDITION` ("order is DELIVERED and can't be cancelled") → Gateway 409 `order_not_cancellable`.
- Worker on `order.cancelled`: `Void` → success: clear `void_pending`. `ErrUnknown` → nil (the sweep owns it; never stall the partition for an outage). `ErrRejected` (for example voiding a captured payment) → `Permanent` (DLQ).
- Sweep void pass (each round, after the payment pass): `CANCELLED AND void_pending AND updated_at < now() - grace`, oldest first, `(updated_at, id)` cursor, `FOR UPDATE SKIP LOCKED`, one tx each: `Void` → clear. Unknown → left for the next round. Rejected → logged `"void rejected"` at error, left set.
- `void_pending` is bookkeeping, not a state: clearing it doesn't bump the version or write an event.

## Steps

### 1. Contracts
- [ ] `order.proto`: `rpc CancelOrder(CancelOrderRequest{order_id}) returns (CancelOrderResponse{order, replayed})`, documented errors.
- [ ] `events.proto`: `OrderCancelled{order_id, reason}`.
- [ ] `make gen`.

### 2. Order database
- [ ] `00009_void_pending.sql`: `void_pending boolean NOT NULL DEFAULT false`, partial index `orders (updated_at, id) WHERE void_pending`.
- [ ] Queries `CancelOrder` (`:one`, `RETURNING version, updated_at`), `GetOrderOwner` (`status`, `customer_id`), `NextPendingVoid`, `ClearVoidPending`. `make sqlc`.

### 3. `ordering`
- [ ] `model.go`: `ErrNotCancellable`, `ReasonCustomerCancelled`, `CustomerCancellable []Status`, `VoidPending{ID, Since}`.
- [ ] `service.go`: `Store.CancelOrder(ctx, id, customerID, from []Status) (Order, replayed bool, error)`; `Service.Cancel(ctx, caller, id)`.
- [ ] `store.go`: `PostgresStore.CancelOrder` (tx: update + event; on no row, read the owner and status: not ours/missing → `ErrNotFound`, `CANCELLED` → replay, else `ErrNotCancellable`); `NextPendingVoid`; `ClearVoidPending`; `EventTypeOrderCancelled`.
- [ ] `rpc.go`: `CancelOrder`; `ErrNotCancellable` → `FailedPrecondition`.
- [ ] Tests: service unit tests (role, replay, error passthrough), rpc test (codes), integration (cancel from each state, replay writes nothing, not-ours → NotFound, cancel racing `ApplyPaymentResult`: exactly one wins and the events match the final state).

### 4. `payment`
- [ ] Worker: `order.cancelled` → `Void` + `ClearVoidPending`.
- [ ] Sweep: `Voids(ctx) int` pass; `Run` calls `Round` then `Voids`.
- [ ] Tests: worker voids and clears; Payment down leaves the flag; rejected → permanent; sweep voids leftovers, leaves them on unknown, skips young ones; end to end: place → authorized → cancel → `Void` called, flag cleared.

### 5. Gateway
- [ ] `NewCancelOrderHandler`: requires `Idempotency-Key`; 200 with the order; `Idempotent-Replayed: true` on replay; `FailedPrecondition` → 409 `order_not_cancellable` with Order's message.
- [ ] Route `POST /v1/orders/{id}/cancel` behind `RequireRole(customer)`.
- [ ] Handler tests.

### 6. Smoke, then commit 1 (code)
- [ ] `scripts/smoke.sh`: place, wait for `AWAITING_RESTAURANT`, cancel, check `CANCELLED`, `order.cancelled` on Kafka, payment `VOIDED` via Payment's `GetPayment`.
- [ ] `make lint test test-int`, `make up` + smoke. Stop for review.

### 7. Docs, then commit 2
- [ ] README "Slice 2" section: happy path + trace, idempotent place, Payment failing (breaker + sweep), cancel + void (also with Payment stopped).
- [ ] `docs/architecture`: cancel ✅ in the state machine, a cancel sequence in `flows.md`, `void_pending` and `order.cancelled` in `data.md`. Stop for review.

## Out of scope
Restaurant reject and its 2-minute timeout, capture on delivery, metrics (slice 7).
