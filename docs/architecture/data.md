# Data, states and events

What is stored where, which states an order and a payment go through, and what travels on Kafka. Back to the [overview](README.md).

## 1. order_db (owned by Order)

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
erDiagram
    restaurants ||--o{ menu_items : "has"
    restaurants ||--o{ orders : "receives"
    orders ||--|{ order_items : "contains"

    restaurants {
        uuid id PK
        text name
        double lat
        double lng
        int prep_minutes
        timestamptz created_at
    }
    menu_items {
        uuid id PK
        uuid restaurant_id FK
        text name
        bigint price_minor "kopecks, > 0"
        boolean available
    }
    orders {
        uuid id PK "UUIDv7"
        uuid customer_id
        uuid restaurant_id FK
        text status "state machine below"
        bigint total_minor
        text currency "UAH"
        double delivery_lat
        double delivery_lng
        text delivery_address
        int version "bumped on every change"
        boolean void_pending "cancelled, payment not voided yet"
        timestamptz created_at
        timestamptz updated_at
    }
    order_items {
        uuid order_id PK, FK
        int line_no PK
        uuid menu_item_id "snapshot, no FK"
        text name "snapshot"
        bigint unit_price_minor "snapshot"
        int quantity "1..20"
    }
    idempotency_keys {
        text scope PK "the customer"
        text key PK "Idempotency-Key header"
        bytea request_hash
        jsonb response "replayed to duplicates"
        timestamptz created_at
    }
    outbox {
        bigserial id PK "publish order"
        uuid event_id UK "Envelope.id"
        text topic
        text key "the order ID"
        text event_type
        bytea payload "serialized Envelope"
        jsonb headers "trace context"
        timestamptz created_at
        timestamptz sent_at "NULL until published"
    }
    processed_messages {
        text consumer PK "consumer group"
        uuid message_id PK "Envelope.id"
        timestamptz processed_at
    }
    aggregate_versions {
        text consumer PK
        text aggregate_id PK "the order ID"
        bigint last_version
        timestamptz updated_at
    }
```

The tables come in three groups:

- **Business:** `restaurants`, `menu_items`, `orders`, `order_items`. Order lines are a **snapshot** of name and price at order time, so a later menu change never alters an existing order.
- **Public-API idempotency:** `idempotency_keys`. The row is inserted in the same transaction as the order. Its primary key is what makes concurrent duplicates wait and then replay the stored response.
- **Messaging:**
  - `outbox` holds events waiting to be published.
  - `processed_messages` and `aggregate_versions` are the inbox: what each consumer group has already applied. They're copied verbatim from [platform/inbox/schema.sql](../../platform/inbox/schema.sql).

  These reference orders only by ID, with no foreign keys: they're logs about the data, not part of it.

Partial index `outbox (id) WHERE sent_at IS NULL`: the relay only ever reads unsent rows, so the index stays tiny however many rows have been sent.

`orders.void_pending` is set by a cancel, in the same transaction, and cleared once Payment confirmed the void (by the payment worker, or by the sweep if Payment was down). It's bookkeeping, not a state: clearing it bumps no version and writes no event. Its partial index `(updated_at, id) WHERE void_pending` holds only the few orders still waiting.

## 2. payment_db (owned by Payment)

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
erDiagram
    payments {
        uuid order_id PK "the idempotency key"
        uuid id UK "UUIDv7"
        text status "AUTHORIZED | CAPTURED | VOIDED | FAILED"
        bigint amount_minor "0 for a void tombstone"
        text currency
        text decline_reason "set when FAILED"
        timestamptz created_at
        timestamptz updated_at
    }
```

There's no foreign key to `orders`: it's another service's database. The link is the `order_id` value, which is also the primary key, so there is **at most one payment per order**, whatever retries happen. A `Void` for an order with no payment yet inserts a `VOIDED` row with amount 0, a **tombstone**, so a late `Authorize` finds it instead of authorizing.

## 3. Order state machine

The full machine from SPEC §5. Transitions marked ✅ exist in code; the rest come with the restaurant and delivery slices.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
stateDiagram-v2
    [*] --> PENDING_PAYMENT: PlaceOrder
    PENDING_PAYMENT --> AWAITING_RESTAURANT: payment authorized ✅
    PENDING_PAYMENT --> FAILED: declined, voided,<br/>or unpaid after 5 min ✅
    PENDING_PAYMENT --> CANCELLED: customer cancels ✅
    AWAITING_RESTAURANT --> PREPARING: restaurant accepts (planned)
    AWAITING_RESTAURANT --> CANCELLED: customer cancels ✅<br/>reject, 2-min timeout (planned)
    PREPARING --> READY: ready (planned)
    PREPARING --> CANCELLED: job unassignable (planned)
    READY --> PICKED_UP: picked up (planned)
    READY --> CANCELLED: job unassignable (planned)
    PICKED_UP --> DELIVERED: delivered, payment captured (planned)
    FAILED --> [*]
    CANCELLED --> [*]
    DELIVERED --> [*]
```

✅ = built (slice 2). Every cancel sets `void_pending`, and the payment is voided afterwards. Every transition is a conditional `UPDATE … WHERE status = <expected>` that bumps `version` and writes an event to the outbox in the same transaction (SPEC §8.4). A transition that doesn't apply is logged, never forced.

## 4. Payment state machine

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
stateDiagram-v2
    [*] --> AUTHORIZED: Authorize (new order ID)
    [*] --> FAILED: Authorize declined
    [*] --> VOIDED: Void before any Authorize<br/>(tombstone, amount 0)
    AUTHORIZED --> CAPTURED: Capture (on delivery, planned caller)
    AUTHORIZED --> VOIDED: Void (order cancelled,<br/>or failed after authorizing)
    CAPTURED --> [*]
    VOIDED --> [*]
    FAILED --> [*]
```

Every operation is idempotent per order: repeating it returns the current payment instead of failing. The only errors are for operations that make no sense, such as capturing a voided payment, voiding a captured one, or authorizing the same order with a different amount (all `FAILED_PRECONDITION`).

## 5. Kafka topics

Created by `order kafka-init` (auto-creation is off on the broker).

| Topic | Partitions | Retention | Key | Producer | Consumer groups |
|---|---|---|---|---|---|
| `orders.events` | 6 | 7 days | order ID | Order (outbox relay) | `order-payment` (Order's payment worker); *planned:* `dispatch`, `gateway-<instance>` |
| `orders.events.dlq` | 1 | 30 days | same as source | consumers (dead letters) | ops, by hand |

The key is the order ID, so all of an order's events land in one partition, in order.

## 6. Events

Every record's value is a protobuf **Envelope** ([envelope.proto](../../proto/deliverit/events/v1/envelope.proto)) around the event message:

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    class Envelope {
        string id  "UUIDv7, the dedup key"
        string type  "e.g. order.placed"
        Timestamp occurred_at
        string aggregate_id  "= the Kafka key"
        int64 aggregate_version  "1, 2, 3…"
        bytes payload  "the event message below"
    }
    class OrderPlaced {
        Order order
    }
    class OrderPaymentAuthorized {
        string order_id
        string payment_id
    }
    class OrderFailed {
        string order_id
        string reason
    }
    class OrderCancelled {
        string order_id
        string reason
    }
    Envelope ..> OrderPlaced : type order.placed
    Envelope ..> OrderPaymentAuthorized : type order.payment_authorized
    Envelope ..> OrderFailed : type order.failed
    Envelope ..> OrderCancelled : type order.cancelled
```

| Type | Version | Written when | Payload |
|---|---|---|---|
| `order.placed` | 1 | the order is created | `OrderPlaced` (the whole order) |
| `order.payment_authorized` | 2 | `PENDING_PAYMENT → AWAITING_RESTAURANT` | `OrderPaymentAuthorized` |
| `order.failed` | 2 | `PENDING_PAYMENT → FAILED` | `OrderFailed`, reason `payment_declined` or `payment_timeout` |
| `order.cancelled` | 2 or 3 | `PENDING_PAYMENT` or `AWAITING_RESTAURANT → CANCELLED` | `OrderCancelled`, reason `customer_cancelled` |

Record headers: `event-type` (so consumers can skip records without decoding them), `traceparent` / `tracestate` (the trace), and on dead letters `dlq-error`, `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset`, `dlq-attempts`.

How consumers use `aggregate_version`: ≤ last applied → duplicate, skipped; = last + 1 → applied; > last + 1 → a gap, sent to the DLQ (it should be impossible).
