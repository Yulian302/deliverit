# Slice 2, Task 3 — Transactional Outbox → Kafka Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Placing an order writes an `order.placed` event to an outbox table in the same transaction, and a single relay publishes outbox rows to Kafka topic `orders.events` (key = order ID), in commit order per order, at least once, with the trace continuing from the HTTP request into the Kafka record.

**Architecture:** Order inserts the event (a protobuf `Envelope`) into `outbox` inside the `PlaceOrder` transaction. A relay goroutine in Order holds a Postgres advisory lock (one active relay across instances), reads unsent rows in `id` order with `FOR UPDATE SKIP LOCKED`, produces them with franz-go (`acks=all`, idempotent producer), and marks them sent in the same transaction. The generic parts (relay loop, Kafka client, topic creation, trace header carrier) live in `platform/`; the SQL stays in Order through sqlc. Topics are created by a one-off `order kafka-init` job, like `order migrate`.

**Tech Stack:** Go 1.26, `github.com/twmb/franz-go` v1.22.3 (`kgo`) + `pkg/kadm` v1.20.0, protobuf, Postgres 17 (advisory locks), sqlc, testcontainers (`modules/kafka` v0.45.0), OpenTelemetry.

**Spec:** `docs/SPEC.md` §6 (Kafka topics, envelope, headers), §8.2 (outbox, relay, per-aggregate ordering), §9.5 (trace context in Kafka headers), §14.3 (one connected trace). Kafka design as agreed 2026-11-27 (artifact "DeliverIt Kafka Design"): 6 partitions, 7 d retention, key = aggregate ID, `acks=all` + idempotent producer, no Kafka transactions, topics created by an init job, auto-create off. Carries the task 2 note on waiting duplicates and `statement_timeout`.

## Scope

- **In:** envelope + `OrderPlaced` protos; `outbox` table; outbox write in `PlaceOrder`; `platform/kafka` (client options, topic creation, header carrier); `platform/outbox` (relay loop, advisory lock); `order kafka-init`; relay wiring in Order; trace propagation DB row → Kafka headers; compose job; smoke check that the event reaches Kafka; the statement-timeout fix from task 2.
- **Out (next tasks):** consumers, the inbox table, version checks, retries-then-DLQ, `orders.events.dlq` usage. The DLQ topic is *created* here (so topic config lives in one place), but nothing writes to it yet. Metrics/dashboards (slice 7); outbox row cleanup (rows are kept; a purge job comes with the slice 7 ops pass).

## Global Constraints

- Everything in the earlier plans' Global Constraints still applies; **commit messages carry no `Co-Authored-By` trailer**.
- Topics (Order owns them): `orders.events` — 6 partitions, `retention.ms` 7 days, `cleanup.policy=delete`; `orders.events.dlq` — 1 partition, 30 days. Replication factor from config, `1` in compose.
- Record: key = aggregate ID (order UUID string); value = serialized `deliverit.events.v1.Envelope`; headers `event-type` (e.g. `order.placed`) and W3C `traceparent` (+ `tracestate` if set).
- Envelope fields: `id` (UUIDv7, also the inbox dedup key later), `type`, `occurred_at`, `aggregate_id`, `aggregate_version`, `payload` (serialized event message).
- Producer: `kgo.RequiredAcks(kgo.AllISRAcks())` with idempotence on (franz-go default), `kgo.RecordDeliveryTimeout(10s)`; default partitioner (murmur2 for keyed records, Java-compatible).
- Relay: one active per DB via `pg_try_advisory_lock(<constant key>)` on a dedicated connection; poll interval `OUTBOX_POLL_INTERVAL` default `200ms`; batch `OUTBOX_BATCH_SIZE` default `100`; on produce failure: roll back (rows stay unsent), back off `200ms → 5s` (doubling, jitter), never skip a row.
- Per-aggregate ordering rule (document it on the outbox table): **a transaction that changes an aggregate updates the aggregate's row before inserting its outbox row**. The row lock then serializes same-aggregate transactions, so their outbox `id`s are in commit order. (`PlaceOrder` inserts the order first — same effect.)
- Order's readiness does **not** depend on Kafka: orders are accepted while Kafka is down; events wait in the outbox.
- New config (Order): `KAFKA_BROKERS` (required, comma-separated), `KAFKA_REPLICATION_FACTOR` (default `1`, used by `kafka-init` only), `OUTBOX_POLL_INTERVAL`, `OUTBOX_BATCH_SIZE`.

## Review Focus

1. **Kafka down or slow:** `POST /v1/orders` still answers 202; the relay keeps the rows, logs, backs off, and publishes everything once Kafka is back — nothing lost, nothing out of order. → `TestRelay_ProduceFailureKeepsRows` (unit), `TestRelay_PublishesInOrderPerKey` (integration).
2. **Relay dies after producing, before marking sent:** the rows are produced again on the next run (at-least-once; consumers dedupe by envelope `id` from task 4). The test pins this so nobody "fixes" it into at-most-once. → `TestRelay_MarkFailureRepublishes`.
3. **Two Order instances:** only one relay publishes at a time; when it stops, the other takes over within a few poll intervals. → `TestRelay_OnlyLockHolderPublishes` (integration).
4. **Waiting duplicate with a slow first transaction** (carried from task 2): a duplicate that waits > 1s on the key lock must still replay, not fail as 502. → `TestPlaceOrder_DuplicateWaitsPastStatementTimeout` (integration).
5. **Replayed requests must not emit events:** 10 racing duplicates → exactly one outbox row. → `TestPlaceOrder_ConcurrentDuplicatesWriteOneEvent` (integration).

---

### Task 3: Outbox, relay and `orders.events`

**Files:**
- Create: `proto/deliverit/events/v1/envelope.proto`, `proto/deliverit/order/v1/events.proto`; regenerated `gen/`
- Create: `services/order/db/migrations/00007_outbox.sql`, `services/order/db/queries/outbox.sql`; sqlc package `services/order/internal/outbox/dbgen/`
- Create: `platform/kafka/kafka.go` (+ `kafka_test.go`, `kafka_integration_test.go`)
- Create: `platform/outbox/relay.go` (+ `relay_test.go`)
- Create: `services/order/internal/outbox/store.go` (relay store + row writer, + `store_integration_test.go`), `services/order/internal/outbox/relay_integration_test.go`
- Modify: `services/order/internal/ordering/{service,store}.go` (+ tests), `services/order/db/queries/ordering.sql`, `services/order/sqlc.yaml`
- Modify: `services/order/main.go` (+ tests: `kafka-init` mode, relay wiring, config), `services/order/.env.example`
- Modify: `deploy/compose/docker-compose.yml` (`order-kafka-init` job, env), `scripts/smoke.sh`, `README.md` (milestone line only if useful)

**Interfaces:**
- **Protos.**
  ```proto
  // proto/deliverit/events/v1/envelope.proto  (package deliverit.events.v1)
  message Envelope {
    string id = 1;                              // UUIDv7, unique per event
    string type = 2;                            // e.g. "order.placed"
    google.protobuf.Timestamp occurred_at = 3;
    string aggregate_id = 4;                    // also the Kafka key
    int64 aggregate_version = 5;
    bytes payload = 6;                          // serialized event message, per type
  }
  // proto/deliverit/order/v1/events.proto
  message OrderPlaced { Order order = 1; }      // type "order.placed", version 1
  ```
- **Schema** (`00007_outbox.sql`): `outbox(id bigserial PRIMARY KEY, event_id uuid NOT NULL UNIQUE, topic text NOT NULL, key text NOT NULL, event_type text NOT NULL, payload bytea NOT NULL, headers jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now(), sent_at timestamptz)`; `CREATE INDEX outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL`. Comment states the ordering rule.
- **Queries** (`outbox.sql`, sqlc package `internal/outbox/dbgen`): `InsertOutbox :exec`; `FetchUnsent :many` (`… WHERE sent_at IS NULL ORDER BY id LIMIT @lim FOR UPDATE SKIP LOCKED`); `MarkSent :exec` (`… WHERE id = ANY(@ids::bigint[])`). `ordering.sql` gains `SetLocalStatementTimeout :exec` = `SELECT set_config('statement_timeout', @ms::text, true)`.
- **`platform/kafka`:**
  - `type Topic struct { Name string; Partitions int32; Retention time.Duration }`.
  - `func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error)` — adds `AllISRAcks`, `RecordDeliveryTimeout(10s)`, and the otel-free defaults above.
  - `func EnsureTopics(ctx context.Context, adm *kadm.Client, replication int16, topics ...Topic) error` — creates missing topics with `retention.ms` and `cleanup.policy=delete`; an existing topic is OK (no error, no change).
  - `type HeaderCarrier []kgo.RecordHeader` implementing `propagation.TextMapCarrier` (Get/Set/Keys) so OTel can inject/extract on records.
- **`platform/outbox`:**
  - `type Message struct { ID int64; Topic, Key, EventType string; Value []byte; Headers map[string]string }`.
  - `type Store interface { WithLock(ctx context.Context, fn func(ctx context.Context) error) error; Publish(ctx context.Context, limit int, send func(ctx context.Context, msgs []Message) error) (int, error) }` — `WithLock` blocks until it holds the advisory lock, runs `fn` while held, and returns when `fn` returns or the lock's connection dies; `Publish` opens a transaction, fetches up to `limit` unsent rows, calls `send`, marks them sent and commits only if `send` succeeded; returns how many it sent.
  - `type Producer interface { ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults }` (satisfied by `*kgo.Client`).
  - `type Relay struct` with `func NewRelay(s Store, p Producer, log *slog.Logger, opts Options) *Relay`, `Options{ PollInterval time.Duration; BatchSize int; MinBackoff, MaxBackoff time.Duration }`, and `func (r *Relay) Run(ctx context.Context) error` (returns `nil` on ctx cancel). For each message `send` starts a PRODUCER span `"<topic> publish"` whose parent is the context extracted from `Headers`, injects it into the record via `kafka.HeaderCarrier`, sets the `event-type` header, and produces the batch with one `ProduceSync` (order preserved per partition).
- **Order `outbox` package:** `func NewStore(pool *pgxpool.Pool, lockKey int64) *Store` implementing `outbox.Store` (lock on a connection from `pool.Acquire`, held for the whole `WithLock`); `const RelayLockKey int64 = 0x6f7264657231` (`"order1"`); `func Insert(ctx context.Context, q *dbgen.Queries, m outbox.Message, eventID uuid.UUID) error` for writers. Trace headers are captured with `otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(m.Headers))`.
- **`ordering` changes:** `Placement` gains nothing; `PostgresStore.PlaceOrder` (create path only) builds the `OrderPlaced` envelope (`aggregate_version` 1, `occurred_at` = order `CreatedAt`, `event_id` UUIDv7) and inserts it through the Order `outbox` writer in the same transaction, after the order rows. Before `InsertIdempotencyKey` it calls `SetLocalStatementTimeout(4000)`, and after it `SetLocalStatementTimeout(1000)` (a waiting duplicate may wait up to 4s — inside the Gateway's 5s budget — then the rest of the transaction keeps the normal 1s limit).
- **Order binary:** new mode `order kafka-init` (creates both topics, exits 0; retries for up to `MIGRATE_WAIT` while the broker comes up). `serve` starts the relay as a goroutine tied to the server's lifetime (stops on shutdown, before the pool closes).
- **Compose:** `order-kafka-init` (same image, `command: ["kafka-init"]`, `depends_on: kafka: service_healthy`); `order` depends on it `service_completed_successfully`; `KAFKA_BROKERS: kafka:9092` for both.

- [ ] **Step 1: Protos and schema.** Write the two protos, the migration, `outbox.sql`, the sqlc entry for `internal/outbox/dbgen`, and `SetLocalStatementTimeout`. `make gen` → clean; `buf breaking --against '.git#branch=main'` → none.
- [ ] **Step 2: Failing `platform/kafka` tests.** `kafka_test.go`: `TestHeaderCarrier` (Set then Get; Set replaces an existing key; Keys lists each once; OTel inject → extract round-trips a span context). `kafka_integration_test.go` (testcontainers Kafka): `TestEnsureTopics_CreatesAndIsIdempotent` (creates `t1` with 6 partitions and `retention.ms=604800000`; second call → nil, partitions unchanged). Run → FAIL. Implement `kafka.go`. Run → PASS.
- [ ] **Step 3: Failing `platform/outbox` relay tests** (`relay_test.go`, fake `Store` and fake `Producer`):
  - `TestRelay_PublishesBatchInOrder`: 3 messages → one `ProduceSync` with records in ID order, key/value/topic copied, `event-type` header set, a `traceparent` header present.
  - `TestRelay_ContinuesStoredTrace`: a message whose `Headers` carry a known `traceparent` → the produced record's `traceparent` has the same trace ID (span is a child).
  - `TestRelay_ProduceFailureKeepsRows` *(Review Focus 1)*: producer errors twice then succeeds → `Publish`'s `send` returned the error twice (store didn't mark), third round marks; waits between attempts grow (fake clock or recorded sleeps).
  - `TestRelay_MarkFailureRepublishes` *(Review Focus 2)*: `send` succeeds but the store's commit fails → next round produces the same messages again.
  - `TestRelay_StopsOnCancel`: cancel ctx → `Run` returns nil within 1s.
  Run → FAIL. Implement `relay.go`. Run → PASS.
- [ ] **Step 4: Failing Order `outbox` store integration tests** (Postgres + Kafka testcontainers, real migrations):
  - `TestStore_PublishMarksSent`: insert 3 rows → `Publish` with a `send` that records → 3 messages in ID order, rows now have `sent_at`; a second `Publish` sends 0.
  - `TestStore_PublishRollsBackOnSendError`: `send` errors → rows still unsent.
  - `TestRelay_OnlyLockHolderPublishes` *(Review Focus 3)*: two relays (two `Store`s, one pool each) against one DB; insert 20 rows → consumed exactly 20 records, no duplicates; cancel the relay holding the lock, insert 5 more → the other relay publishes them within 2s.
  - `TestRelay_PublishesInOrderPerKey` *(Review Focus 1)*: insert 3 rows per key for 5 keys (interleaved) → consuming `orders.events`, each key's records arrive in insert order.
  Run → FAIL. Implement `services/order/internal/outbox/store.go`. Run → PASS.
- [ ] **Step 5: Failing `ordering` integration tests:**
  - `TestPlaceOrder_WritesOrderPlacedEvent`: after `PlaceOrder`, one outbox row: topic `orders.events`, key = order ID, `event_type` `order.placed`; payload decodes to an `Envelope` with `aggregate_version` 1 and an `OrderPlaced` whose order ID and total match.
  - `TestPlaceOrder_ConcurrentDuplicatesWriteOneEvent` *(Review Focus 5)*: the 10-way race → exactly one outbox row for that order.
  - `TestPlaceOrder_FailedAttemptWritesNoEvent`: unavailable item → zero outbox rows.
  - `TestPlaceOrder_DuplicateWaitsPastStatementTimeout` *(Review Focus 4)*: a test transaction inserts the key row (same scope/key/hash) and holds it 1.5s before writing a response and committing; meanwhile `PlaceOrder` with that key → succeeds with `replayed == true` (no error) after ~1.5s.
  Run → FAIL. Implement the `ordering` changes. Run `go test -race -tags integration ./services/order/...` → PASS.
- [ ] **Step 6: Failing Order binary tests** (`main_test.go`): `TestOrder_MissingKafkaBrokersFails` (serve without `KAFKA_BROKERS` → config error naming it); `TestOrder_KafkaInitMode` (integration-tagged, testcontainers Kafka: `start(ctx, []string{"kafka-init"}, …)` → nil; both topics exist). Run → FAIL. Wire config, `kafka-init`, and the relay goroutine in `main.go`. Run → PASS.
- [ ] **Step 7: Compose, smoke, docs.** Compose job and env as above; `.env.example` gains `KAFKA_BROKERS=localhost:9094`. `scripts/smoke.sh`, in the order step: after the race, read `orders.events` from inside the Kafka container (`docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders.events --from-beginning --property print.key=true --property print.headers=true --timeout-ms 10000`) and assert exactly one record whose key is the order ID and whose headers contain `event-type:order.placed`. In the trace step, assert the place-order trace contains an `order PRODUCER orders.events publish` span (find the trace by the `X-Trace-Id` of the first race response).
- [ ] **Step 8: Verify end to end.** `make test`, `make test-int`, `make lint` → clean. `make clean && make up && make smoke` → passes. By hand: `docker compose stop kafka`, place an order → 202; `docker compose start kafka` → within ~10s the event shows in Kafka UI (http://localhost:8090). Record the result in the ledger.
- [ ] **Step 9: Stop for author review.** Commit after approval on branch `slice-2-task-3-outbox`: `feat(order): transactional outbox and relay to orders.events`. Push, PR, checks green.
