# Runtime flows

Sequence diagrams of what happens at runtime: first in the order an order lives through it, then a courier's GPS and liveness. Back to the [overview](README.md).

1. [Placing an order](#1-placing-an-order) (idempotent, one transaction)
2. [The outbox relay](#2-the-outbox-relay) (DB → Kafka)
3. [The payment worker](#3-the-payment-worker) (Kafka → Payment → order moves on)
4. [The sweep](#4-the-sweep-when-the-outcome-is-unknown) (when the outcome is unknown)
5. [The circuit breaker](#5-the-circuit-breaker)
6. [Cancelling an order](#6-cancelling-an-order) (and voiding its payment)
7. [Inside the consumer](#7-inside-the-consumer) (partitions, retries, DLQ)
8. [One trace across everything](#8-one-trace-across-everything)
9. [Courier GPS](#9-courier-gps) (phone → Gateway → Kafka → Location → Redis)
10. [Courier liveness](#10-courier-liveness) (the sweeper, online and offline events)

---

## 1. Placing an order

`POST /v1/orders` with an `Idempotency-Key`. Everything Order does happens in **one transaction**, so the order, its idempotency key and its `order.placed` event are saved together or not at all (SPEC §7.1, §8.1).

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant C as Customer
    participant G as Gateway
    participant O as Order (ordering)
    participant DB as order_db

    rect rgb(255, 255, 255)
        C->>G: POST /v1/orders (Bearer JWT, Idempotency-Key, body)
        G->>G: verify JWT (EdDSA, issuer, audience, expiry)
        G->>O: PlaceOrder (Connect) + caller identity headers + 5s deadline
        O->>O: validate, hash the request body
        O->>DB: BEGIN
        O->>DB: INSERT idempotency_keys (scope = customer, key, request_hash)
        alt the key is new
            O->>DB: read menu prices (never trust the client's)
            O->>DB: INSERT orders (PENDING_PAYMENT, version 1) + order_items
            O->>DB: INSERT outbox order.placed (+ traceparent of this request)
            O->>DB: store the response on the key row
            O->>DB: COMMIT
            O-->>G: the order (PENDING_PAYMENT)
            G-->>C: 202 Accepted + Location
        else a duplicate is still in flight
            Note over O,DB: the INSERT waits on the key's primary key<br/>until the first transaction commits
            O->>DB: read the stored response
            O-->>G: the original response, replayed = true
            G-->>C: 202 + Idempotent-Replayed: true (same body)
        else same key, different body
            O-->>G: AlreadyExists
            G-->>C: 422 idempotency_key_reused
        end
    end
```

The response doesn't wait for payment: payment happens asynchronously (sections 3 and 4).

## 2. The outbox relay

Moves `outbox` rows to Kafka. One relay per database is active (advisory lock). Delivery is **at least once**: a row is marked sent only after Kafka acknowledged it (SPEC §8.2).

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant R as Relay (Order)
    participant DB as order_db
    participant K as Kafka orders.events

    rect rgb(255, 255, 255)
        R->>DB: pg_try_advisory_lock (on a dedicated connection)
        Note over R,DB: other instances retry every 500ms,<br/>and take over if this connection dies
        loop every 200ms when idle
            R->>DB: BEGIN
            R->>DB: SELECT … FROM outbox WHERE sent_at IS NULL<br/>ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
            R->>K: ProduceSync(batch), key = order ID,<br/>headers event-type + traceparent, acks=all
            alt Kafka acknowledged
                K-->>R: ok
                R->>DB: UPDATE outbox SET sent_at = now()
                R->>DB: COMMIT
            else Kafka down or slow
                K-->>R: error
                R->>DB: ROLLBACK (rows stay unsent)
                R->>R: back off 200ms → 5s (jitter), then retry the same rows
            end
        end
    end
```

If the relay dies between Kafka's ack and the `COMMIT`, those rows are published again: consumers deduplicate (section 3).

## 3. The payment worker

Order consumes its own `orders.events` (group `order-payment`) and pays for each new order. The call to Payment runs **inside** the inbox transaction. That's safe because `Authorize` is idempotent per order: if the transaction rolls back and the event is retried, Payment returns the same payment.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant K as Kafka orders.events
    participant W as Consumer worker (Order)
    participant DB as order_db
    participant PC as Payment client
    participant P as Payment
    participant PDB as payment_db

    rect rgb(255, 255, 255)
        K->>W: record order.placed (key = order ID)
        W->>W: decode the Envelope, start a CONSUMER span
        W->>DB: BEGIN
        W->>DB: INSERT processed_messages (group, event ID) ON CONFLICT DO NOTHING
        Note over W,DB: 0 rows → duplicate: ROLLBACK, mark the offset, done
        W->>DB: lock aggregate_versions (group, order ID), check version = last + 1
        W->>PC: Authorize(order ID, total, currency)
        PC->>P: Authorize (2s per attempt, up to 3, through the breaker)
        P->>PDB: INSERT payments … ON CONFLICT (order_id) DO NOTHING
        Note over P,PDB: the order ID is the idempotency key:<br/>a repeat returns the existing payment
        P-->>PC: Payment {status, id}
        alt AUTHORIZED
            W->>DB: UPDATE orders SET status = AWAITING_RESTAURANT, version + 1<br/>WHERE id = … AND status = PENDING_PAYMENT
            W->>DB: INSERT outbox order.payment_authorized
        else FAILED (declined) or VOIDED
            W->>DB: UPDATE orders SET status = FAILED … WHERE status = PENDING_PAYMENT
            W->>DB: INSERT outbox order.failed (payment_declined / payment_timeout)
        else outcome unknown (timeouts, Payment down, breaker open)
            Note over W: change nothing: the order stays PENDING_PAYMENT<br/>and the sweep resolves it (section 4)
        end
        W->>DB: UPDATE aggregate_versions, COMMIT
        W->>K: mark the offset (committed in the background)
    end
```

Two edge cases:

- **The sweep got there first.** The `UPDATE` matches nothing. If the order ended `FAILED` or `CANCELLED` while this payment is authorized, the worker voids it, so no money stays reserved.
- **Payment rejected the request** (`FAILED_PRECONDITION`: same order, different amount). That's a bug, not a transient failure: the event goes straight to the DLQ.

## 4. The sweep, when the outcome is unknown

The case that makes this whole step necessary: Payment **did** authorize, but its answer never arrived (`PSP_TIMEOUT_RATE=1` simulates it). "Unknown" must never become "failed" (SPEC §8.5).

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant W as Payment worker
    participant S as Sweep (every 30s)
    participant DB as order_db
    participant P as Payment

    rect rgb(255, 255, 255)
        W->>P: Authorize(order 42)
        Note over P: stores AUTHORIZED, then never answers
        W--xP: 2s timeout, 3 attempts
        Note over W: outcome unknown → order 42 stays PENDING_PAYMENT

        S->>DB: BEGIN
        S->>DB: next PENDING_PAYMENT order older than 30s,<br/>after the cursor, FOR UPDATE SKIP LOCKED
        DB-->>S: order 42 (locked until COMMIT)
        S->>P: GetPayment(order 42)  (asked first, never Authorize first)
        alt payment found
            P-->>S: AUTHORIZED
            S->>DB: → AWAITING_RESTAURANT + order.payment_authorized
        else not found, and younger than 5 min
            P-->>S: NotFound
            S->>P: Authorize(order 42) with the same key
            P-->>S: the result
            S->>DB: move the order on as in section 3
        else not found, and older than 5 min
            P-->>S: NotFound
            S->>P: Void(order 42)
            Note over P: records a VOIDED tombstone,<br/>so a late Authorize can't succeed
            S->>DB: → FAILED (payment_timeout) + order.failed
        else Payment unreachable
            Note over S: leave it: next round. Never fail an order<br/>while an authorization might still be live
        end
        S->>DB: COMMIT
    end
```

Each round visits every pending order at most once: the cursor `(created_at, id)` moves past orders it can't resolve yet.

## 5. The circuit breaker

The Payment client wraps every attempt in a breaker (`sony/gobreaker`). Only `Unavailable` and `DeadlineExceeded` count as failures. A decline, `NotFound` or a rejected request means Payment is working.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
stateDiagram-v2
    [*] --> Closed
    Closed --> Open: 5 failed attempts in a row
    Open --> HalfOpen: after 10s
    HalfOpen --> Closed: the one probe succeeds
    HalfOpen --> Open: the probe fails
    note right of Closed
        calls go through;
        a success resets the count
    end note
    note right of Open
        every call fails at once
        without reaching Payment
        (outcome unknown)
    end note
```

While it's open, the worker leaves new orders `PENDING_PAYMENT` in under a millisecond each, so an outage never stalls a partition. Once Payment is back, the sweep's calls close the breaker again and the pending orders get paid.

## 6. Cancelling an order

A customer can cancel while the order is `PENDING_PAYMENT` or `AWAITING_RESTAURANT`. The cancel itself touches only Order's database, so it works even while Payment is down. The void follows asynchronously, through the same outbox → worker path, with the sweep as a backstop.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant C as Customer
    participant G as Gateway
    participant O as Order (RPC)
    participant DB as order_db
    participant W as Payment worker
    participant S as Sweep
    participant P as Payment

    rect rgb(255, 255, 255)
        C->>G: POST /v1/orders/{id}/cancel (Idempotency-Key)
        G->>O: CancelOrder(id), caller = the customer
        O->>DB: BEGIN
        O->>DB: UPDATE orders SET status = CANCELLED, void_pending = true, version + 1<br/>WHERE id = … AND customer_id = caller<br/>AND status IN (PENDING_PAYMENT, AWAITING_RESTAURANT)
        alt 1 row
            O->>DB: INSERT outbox order.cancelled, COMMIT
            O-->>G: the order (CANCELLED)
            G-->>C: 200
        else 0 rows, already CANCELLED
            O-->>G: the order, replayed
            G-->>C: 200, Idempotent-Replayed: true
        else 0 rows, another state
            G-->>C: 409 order_not_cancellable
        end

        Note over W: relay → Kafka → worker, as in sections 2–3
        W->>P: Void(order ID)
        alt voided
            P-->>W: VOIDED (or a tombstone if it had no payment)
            W->>DB: void_pending = false (in the inbox transaction)
        else outcome unknown (Payment down, breaker open)
            Note over W: leave void_pending set, the event is done
            S->>DB: next order with void_pending, older than 30s,<br/>FOR UPDATE SKIP LOCKED
            S->>P: Void(order ID), every round until it works
            S->>DB: void_pending = false, COMMIT
        end
    end
```

Why every cancel voids, even of an order that was never paid: the worker's `Authorize` may still be on its way, or may have committed at Payment and timed out for us. The void either releases that authorization or leaves a `VOIDED` tombstone, which turns a late `Authorize` into a no-op. No cancelled order can end with money reserved.

Races, all settled by the order's row lock and conditional updates:

| Race | Result |
|---|---|
| Cancel vs. the worker's payment transition | Whichever commits first wins. If cancel wins, the worker's `UPDATE … WHERE status = PENDING_PAYMENT` matches nothing; it sees `CANCELLED` and voids. If payment wins, the cancel applies from `AWAITING_RESTAURANT`. |
| `order.placed` and `order.cancelled` | Same key, so same partition: always processed in that order. |
| Cancel repeated | The second finds `CANCELLED` and writes nothing: one event, one void. |

## 7. Inside the consumer

`platform/consumer` is generic: Order's payment worker is just the `Handler` plugged into it. One goroutine per partition gives per-order ordering, with partitions running in parallel (SPEC §8.2, §9.2).

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart TB
    kafka[["Kafka: 6 partitions"]]
    poll["poll loop<br/>PollRecords(max 100)<br/>never waits on a handler"]
    kafka --> poll

    subgraph parts["one queue + one goroutine per assigned partition"]
        q0["partition 0 queue"] --> w0["worker 0"]
        q1["partition 1 queue"] --> w1["worker 1"]
        qn["… partition n"] --> wn["worker n"]
    end
    poll -- "split by partition" --> q0 & q1 & qn
    q0 -. "≥ 4 batches queued:<br/>pause fetching this partition only" .-> poll

    w0 --> handle{"decode the<br/>Envelope"}
    handle -- "malformed" --> dlq[["&lt;topic&gt;.dlq<br/>+ dlq-error, dlq-attempts …"]]
    handle -- "ok" --> tx["inbox.Process:<br/>dedup → version check → Handler → commit"]
    tx -- "applied or duplicate" --> mark["mark offset"]
    tx -- "transient error" --> retry["retry in place<br/>200ms → 5s backoff"]
    retry -- "up to 5 attempts" --> tx
    retry -- "5th failure" --> dlq
    tx -- "permanent error<br/>(e.g. version gap)" --> dlq
    dlq --> mark
    mark --> commit["offsets committed in the background,<br/>on revoke, and on shutdown"]
```

A record is marked only after it was **applied, found to be a duplicate, or dead-lettered**. A crash at any point therefore means redelivery, never loss, and redelivery is harmless because of the inbox.

## 8. One trace across everything

The W3C `traceparent` travels with every hop, including through the database and Kafka, so placing an order is **one** trace in Tempo (SPEC §9.5, §14.3). `make smoke` checks it.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    a["gateway<br/>SERVER POST /v1/orders"] --> b["gateway<br/>CLIENT PlaceOrder"]
    b -- "HTTP headers" --> c["order<br/>SERVER PlaceOrder"]
    c --> d["order<br/>CLIENT INSERT … (pgx)"]
    c -- "outbox.headers (jsonb)" --> e["order<br/>PRODUCER orders.events publish"]
    e -- "Kafka record headers" --> f["order<br/>CONSUMER orders.events process"]
    f --> g["order<br/>CLIENT PaymentService/Authorize"]
    g -- "HTTP headers" --> h["payment<br/>SERVER PaymentService/Authorize"]
```

The relay runs long after the request has finished, so the trace context is **stored** in the outbox row when the order is written, and the relay continues the trace from there.

## 9. Courier GPS

A courier's phone streams points over one WebSocket. Nothing waits on a point: each step hands it on, and a lost point is replaced by the next one a few seconds later.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant P as Courier phone
    participant G as Gateway
    participant K as Kafka courier.gps
    participant L as Location ingester
    participant R as Redis

    P->>G: GET /ws/courier<br/>Sec-WebSocket-Protocol: bearer, JWT
    G->>G: check JWT, role courier, Origin
    G-->>P: 101 Switching Protocols (bearer)
    loop every few seconds
        P->>G: {"lat", "lng", "seq", "ts"}
        G->>K: produce GpsPoint (key = courier ID from the JWT, acks=1)
    end
    K->>L: fetch (group location, one loop per partition)
    L->>L: Validate: ranges, seq, clock skew<br/>(invalid → logged and dropped)
    L->>R: save script (one Lua call, atomic)
    Note over R: drop unless seq > stored seq<br/>HSET courier:ID, GEOADD, ZADD last_seen<br/>PUBLISH pos.courier.ID if ≥ 1s since the last<br/>PUBLISH pos.ops if ≥ 5s since the last<br/>SADD couriers:woke unless reported
    L->>K: mark the offset (committed in the background)
```

- **The courier ID comes from the token**, never from the message, so a courier can only move themselves.
- **Out-of-order and duplicate points** are harmless: the script keeps the highest `seq`, so a replay or a reordered batch never moves a courier backwards.
- **If Redis is down**, the ingester retries the same point until it's back (and `/readyz` fails), then carries on from the committed offset.

## 10. Courier liveness

The sweeper turns "is GPS arriving?" into `courier.online` / `courier.offline` events. It runs on one Location instance (advisory lock) and ticks every 2s: woken couriers first, then everyone it has as live or suspect.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
sequenceDiagram
    autonumber
    participant S as Sweeper
    participant R as Redis
    participant DB as location_db
    participant Rel as Outbox relay
    participant K as Kafka couriers.events

    Note over S,R: 1. Woken couriers (first GPS, or GPS again after lost)
    S->>R: SRANDMEMBER couriers:woke 500
    S->>DB: states of those couriers
    S->>R: ZMSCORE couriers:last_seen
    loop each woken courier not already live
        S->>DB: BEGIN, insert or UPDATE … WHERE state = from,<br/>outbox courier.online, COMMIT
    end
    S->>R: HSET reported = 1 (their next points don't wake them)
    S->>R: SREM couriers:woke

    Note over S,R: 2. Silent couriers
    S->>DB: couriers live or suspect
    S->>R: ZMSCORE couriers:last_seen
    alt silent ≥ 30s, live
        S->>DB: live → suspect (no event)
    else silent ≥ 90s
        S->>R: mark lost: HDEL reported,<br/>only if last_seen is still that old
        alt a point arrived just now
            R-->>S: 0: leave the courier alone
        else still silent
            R-->>S: 1
            S->>DB: BEGIN, UPDATE … → lost, outbox courier.offline, COMMIT
        end
    else GPS again within 90s, suspect
        S->>DB: suspect → live (no event)
    end

    Rel->>DB: unsent rows, in id order
    Rel->>K: produce (key = courier ID), then mark sent
```

Every step is safe to repeat, which is what makes a crash anywhere harmless:

- **Postgres fails after Redis was told "lost":** the next tick finds the courier still live in Postgres and still silent, and tries again. If GPS came back in between, the courier is woken, Postgres still says live, and nothing is emitted, which is right: no offline was ever announced.
- **The sweeper dies after recording an online, before acking:** the courier is still in `couriers:woke`; the next tick finds it live and only marks and acks it.
- **Redis loses its data:** every courier looks unreported and is woken; Postgres says live, so no events go out, only the flags come back.

