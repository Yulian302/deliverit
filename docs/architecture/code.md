# Code structure (UML)

UML class diagrams of the parts with the most moving pieces. Go has no classes: a "class" here is a struct with its methods, `<<interface>>` is a Go interface, and `<<function>>` is a function type. Only the important members are shown, and `error` results are left out. Back to the [overview](README.md).

Notation: `+` exported, `-` unexported; `..|>` implements an interface; `-->` uses or holds; `*--` owns (created and stopped with it).

## 1. Event consumption: `platform/consumer` + `platform/inbox`

The generic machinery that applies each Kafka event exactly once. A service only supplies a `Handler`.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    direction LR
    class Consumer {
        -client *kgo.Client
        -parts map~topicPartition, partition~
        +New(brokers, inbox, Handler, log, Options) Consumer
        +Run(ctx) error
        -assigned(partitions)
        -revoked(partitions)
        -lost(partitions)
        -shutdown()
    }
    class Options {
        +Group string
        +Topics []string
        +MaxAttempts int = 5
        +MinBackoff, MaxBackoff = 200ms, 5s
        +AttemptTimeout = 30s
        +MaxPollRecords int = 100
    }
    class partition {
        -queue [][]Record
        -paused bool
        -push(batch)
        -pop() batch
        -run(ctx, worker)
    }
    class worker {
        -handle(ctx, record)
        -attempt(ctx, Event) Outcome
        -deadLetter(ctx, record, cause, attempts)
    }
    class Handler {
        <<function>>
        func(ctx, tx pgx.Tx, Event) error
    }
    class Event {
        +ID uuid
        +Type string
        +AggregateID string
        +Version int64
        +Payload []byte
        +Topic, Partition, Offset
    }
    class processor {
        <<interface>>
        +Process(ctx, Message, apply) Outcome
    }
    class Inbox {
        -pool *pgxpool.Pool
        -consumer string
        +New(pool, consumer) Inbox
        +Process(ctx, Message, apply) Outcome
    }
    class Message {
        +ID uuid
        +AggregateID string
        +Version int64
    }
    class Outcome {
        <<enumeration>>
        Applied
        Duplicate
    }

    Consumer --> Options
    Consumer *-- partition : one per assigned partition
    partition --> worker : runs records through
    worker --> processor
    worker --> Handler : calls inside the tx
    worker ..> Event : decodes records into
    Inbox ..|> processor
    Inbox ..> Message
    Inbox ..> Outcome
```

`worker` depends on the small `processor` interface, not on `*Inbox` itself, so its retry and DLQ logic is unit-tested with a fake (`worker_test.go`). The real `Inbox` is tested against Postgres.

## 2. Event publishing: `platform/outbox` + `pgoutbox`

The relay and its Postgres store are both generic and shared by every service with an outbox (Order, Location). Each service only creates the `outbox` table in its own migrations and picks its own lock key.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    direction LR
    class Relay {
        -store Store
        -prod Producer
        -opts Options
        +NewRelay(Store, Producer, log, Options) Relay
        +Run(ctx) error
    }
    class Store {
        <<interface>>
        +WithLock(ctx, fn) error
        +Publish(ctx, limit, send) int
    }
    class Producer {
        <<interface>>
        +ProduceSync(ctx, records) ProduceResults
    }
    class OutboxMessage {
        +ID int64
        +Topic, Key, EventType string
        +Value []byte
        +Headers map~string,string~
    }
    class PgoutboxStore {
        -pool *pgxpool.Pool
        -lockKey int64
        +WithLock(ctx, fn) error
        +Publish(ctx, limit, send) int
    }
    class kgoClient["kgo.Client (franz-go)"]
    class pg {
        <<package>>
        +WithLock(ctx, pool, key, fn) error
        +ErrLockLost
    }

    Relay --> Store
    Relay --> Producer
    Store ..> OutboxMessage : hands batches of
    PgoutboxStore ..|> Store : platform/outbox/pgoutbox
    PgoutboxStore ..> pg : WithLock, session advisory lock
    kgoClient ..|> Producer
```

`pgoutbox.Write(ctx, tx, …)` is the other half: business transactions call it to add a row, in the same transaction as the change.

## 3. The Payment service: `services/payment/internal/payments`

The standard service layering: transport → rules → storage.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    direction LR
    class Handler {
        -svc *Service
        +Authorize(ctx, req) AuthorizeResponse
        +Capture(ctx, req) CaptureResponse
        +Void(ctx, req) VoidResponse
        +GetPayment(ctx, req) GetPaymentResponse
        -toConnectError(err) error
    }
    class Service {
        -store Store
        -chaos Chaos
        -now func() Time
        +Authorize(ctx, orderID, amount, currency) Payment
        +Capture(ctx, orderID) Payment
        +Void(ctx, orderID) Payment
        +Get(ctx, orderID) Payment
    }
    class Store {
        <<interface>>
        +Insert(ctx, Payment) bool
        +Get(ctx, orderID) Payment
        +SetStatus(ctx, orderID, from, to) Payment, bool
    }
    class PostgresStore {
        -q *dbgen.Queries
    }
    class Chaos {
        +Latency, Jitter Duration
        +FailRate, DeclineRate, TimeoutRate float64
        +Rand func() float64
        +Sleep func(ctx, d)
        +Validate() error
        +Enabled() bool
    }
    class Payment {
        +ID, OrderID uuid
        +Status Status
        +AmountMinor int64
        +Currency, DeclineReason string
        +CreatedAt, UpdatedAt Time
        -tombstone() bool
    }
    class Status {
        <<enumeration>>
        AUTHORIZED
        CAPTURED
        VOIDED
        FAILED
    }
    class PaymentServiceHandler {
        <<interface>>
        generated by buf (paymentv1connect)
    }

    Handler ..|> PaymentServiceHandler
    Handler --> Service
    Service --> Store
    Service --> Chaos
    PostgresStore ..|> Store
    Service ..> Payment
    Payment --> Status
```

`Route(svc, log)` wraps the `Handler` with the tracing interceptor and the access log; `main.go` mounts it. In tests the `Store` is an in-memory fake (`memStore`), and `Chaos.Rand` / `Chaos.Sleep` are replaced so misbehaviour is predictable.

## 4. The payment step in Order: `services/order/internal/payment` + `ordering`

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    direction LR
    class Client {
        -rpc PaymentServiceClient
        -breaker CircuitBreaker~any~
        -opts ClientOptions
        +NewClient(rpc, log, ClientOptions) Client
        +Authorize(ctx, orderID, amount, currency) Outcome
        +Get(ctx, orderID) Outcome, found
        +Void(ctx, orderID) error
    }
    class ClientOptions {
        +AttemptTimeout = 2s
        +Attempts = 3
        +BreakerFailures = 5
        +BreakerOpenFor = 10s
    }
    class Outcome {
        +Status PaymentStatus
        +PaymentID uuid
        +DeclineReason string
    }
    class Errors {
        <<sentinel errors>>
        ErrUnknown : timeout, unavailable, breaker open
        ErrRejected : invalid request, never retried
    }
    class NewWorker {
        <<function>>
        NewWorker(Client, log) consumer.Handler
    }
    class Sweep {
        -pool *pgxpool.Pool
        -c *Client
        -opts SweepOptions
        +NewSweep(pool, Client, log, SweepOptions) Sweep
        +Run(ctx) error
        +Round(ctx) int
        +Voids(ctx) int
        -one(ctx, before, cursor)
        -void(ctx, before, cursor)
        -decide(ctx, Pending) PaymentResult, decided
    }
    class SweepOptions {
        +Interval = 30s
        +Grace = 30s
        +Timeout = 5m
        +Batch = 50
    }
    class ordering {
        <<package functions>>
        +ApplyPaymentResult(ctx, tx, orderID, PaymentResult) applied, current
        +NextPendingPayment(ctx, tx, before, after) Pending, ok
        +NextPendingVoid(ctx, tx, before, after) VoidPending, ok
        +ClearVoidPending(ctx, tx, orderID)
    }
    class PaymentResult {
        +Authorized bool
        +PaymentID uuid
        +Reason string
    }
    class Pending {
        +ID uuid
        +TotalMinor int64
        +Currency string
        +CreatedAt Time
    }
    class consumerHandler["consumer.Handler"] {
        <<function>>
    }
    class PaymentServiceClient {
        <<interface>>
        generated by buf (paymentv1connect)
    }

    Client --> ClientOptions
    Client --> PaymentServiceClient
    Client ..> Outcome
    Client ..> Errors
    NewWorker --> Client
    NewWorker ..> consumerHandler : returns
    NewWorker --> ordering
    Sweep --> Client
    Sweep --> SweepOptions
    Sweep --> ordering
    ordering ..> PaymentResult
    ordering ..> Pending
```

How they connect at runtime ([main.go](../../services/order/main.go)): one `Client` is shared by the worker and the sweep, so they share **one breaker**. While Payment is down, a failing sweep keeps the breaker open for the worker too, and the sweep's successful call after recovery closes it for both.

Both turn Payment's answer into a `PaymentResult` with the same function, `resultFor`:

| Payment status | Order result |
|---|---|
| `AUTHORIZED`, `CAPTURED` | authorized → `AWAITING_RESTAURANT` |
| `FAILED` | declined → `FAILED` (`payment_declined`) |
| `VOIDED` | failed → `FAILED` (`payment_timeout`) |
| error `ErrUnknown` | nothing changes; the order stays `PENDING_PAYMENT` |

## 5. The liveness sweeper: `services/location/internal/liveness`

The sweeper sits between two stores, and each is an interface **owned by the sweeper**, listing only what it calls. `*positions.RedisStore` satisfies `Positions` without knowing the interface exists, and the unit tests swap both for in-memory fakes with a fake clock.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
classDiagram
    direction LR
    class Sweeper {
        -pos Positions
        -store Store
        -now func() Time
        -opts Options
        +NewSweeper(Positions, Store, pool, now, log, Options) Sweeper
        +Run(ctx) error
        +Tick(ctx) error
    }
    class Positions {
        <<interface>>
        +Woken(ctx, limit) []UUID
        +MarkReported(ctx, ids)
        +AckWoken(ctx, ids)
        +LastSeen(ctx, ids) map~UUID,Time~
        +MarkLost(ctx, id, seenBefore) bool
    }
    class Store {
        <<interface>>
        +States(ctx, ids) map~UUID,State~
        +Active(ctx) map~UUID,State~
        +Apply(ctx, Transition) bool
    }
    class Transition {
        +CourierID UUID
        +From, To State
        +LastSeen, At Time
    }
    class RedisStore["positions.RedisStore"]
    class PGStore {
        -pool *pgxpool.Pool
    }
    class LivenessRules {
        <<package>>
        +Classify(age) State
        +Event(from, to) string
    }

    Sweeper --> Positions
    Sweeper --> Store
    Sweeper ..> LivenessRules : decides with
    Store ..> Transition : applies
    RedisStore ..|> Positions
    PGStore ..|> Store
    PGStore ..> LivenessRules : Event picks the outbox event
```

- **Rules are pure functions.** `Classify` (age → state) and `Event` (move → event or none) hold every business decision and are table-tested without any store.
- **`Apply` is conditional.** It moves a courier only if it is still in `From`, so a stale decision does nothing instead of corrupting the state.
- **`Run` vs `Tick`.** `Run` is the production loop: it takes the lock and ticks every 2s. `Tick` is one round, exported so tests drive it step by step with a fake clock instead of sleeping 90 seconds.

