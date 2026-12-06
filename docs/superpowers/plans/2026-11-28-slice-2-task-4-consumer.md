# Slice 2, Task 4 — Consumer Platform (per-partition workers, inbox, versions, DLQ) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A reusable Kafka consumer in `platform/` that runs one goroutine per assigned partition and applies each event exactly once to the service's database. Each event's side effect, inbox row and aggregate version are written in one transaction. The offset is marked only after that transaction commits. Failures retry in place and then go to `<topic>.dlq`. Task 5's payment worker is its first user.

**Architecture:** `platform/inbox` owns the generic SQL: the `processed_messages` and `aggregate_versions` tables, plus `Inbox.Process`, which opens a transaction and runs the dedup check, the version check, the handler's side effect and the version bump. `platform/consumer` owns the Kafka side: a franz-go group consumer with `AutoCommitMarks` and `BlockRebalanceOnPoll` that hands each partition's records to that partition's worker goroutine. Workers decode the envelope, call `Inbox.Process`, retry with backoff, dead-letter, and mark the record. Unlike the outbox, the SQL lives in `platform` and not in the service through sqlc, because these tables and queries are identical in every consuming service (Order now, Dispatch later). The service only owns the migration that creates them.

**Tech Stack:** Go 1.26, franz-go `kgo` v1.22.3 (group consumer, `AutoCommitMarks`, `BlockRebalanceOnPoll`; pattern: franz-go `examples/goroutine_per_partition_consuming/autocommit_marks`), pgx v5, protobuf (`deliverit.events.v1.Envelope`), OpenTelemetry, testcontainers (Postgres + `kafkatest`).

**Spec:** `docs/SPEC.md` §6 (topics, envelope, `event-type` header), §8.1 (inbox row `processed_messages(consumer, message_id)` in the same transaction as the side effect), §8.2 (per-partition sequential processing; offset after DB commit; `last_applied_version` rules; transient failures retry in place with exponential backoff, 5 attempts then `<topic>.dlq` with the error in headers; unparseable → DLQ immediately), §9.2 (one goroutine per assigned partition, bounded poll size), §9.3 (stop after the current message, commit offsets, leave the group cleanly), §9.5 (trace context from Kafka headers). Consumer shape as agreed 2026-11-27: one goroutine per partition, plain for loop over its records, offset marked only after the DB transaction commits, no flat `RecordIter`.

## Scope

- **In:** `platform/inbox` (schema + `Process`), `platform/consumer` (group consumer, workers, retry/backoff, DLQ, tracing, graceful stop), `platform/pg/pgtest` (throwaway Postgres for tests, the twin of `kafkatest`). All tested against real Postgres and Kafka.
- **Out (task 5):** any service using it, meaning Order's `00008_inbox.sql` migration, consumer config and env, and wiring in `main.go`. Also out: the payment worker itself, the `dlq_messages_total` metric (slice 7; this task logs at error level with a stable message for now), retry topics with delays (upgrade path), and inbox row cleanup (slice 7 ops pass).

## Global Constraints

- Everything in the earlier plans' Global Constraints still applies. **Commit messages carry no `Co-Authored-By` trailer.**
- Inbox tables (copied verbatim into each service's migration, starting in task 5):
  `processed_messages(consumer text NOT NULL, message_id uuid NOT NULL, processed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (consumer, message_id))`;
  `aggregate_versions(consumer text NOT NULL, aggregate_id text NOT NULL, last_version bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (consumer, aggregate_id))`.
- Version rules (§8.2): `version ≤ last` → duplicate: skip, mark. `version == last + 1` → apply. `version > last + 1` → gap: a **permanent** error that goes straight to the DLQ (retrying can't fill a gap in a sequentially read partition). A missing `aggregate_versions` row means `last = 0`. Every event advances the version, including types the handler ignores, otherwise the next event would look like a gap.
- Retries: up to **5 attempts** per record, backoff `200ms → 5s` (doubling, full jitter) between them, then the DLQ. Unparseable envelope or `consumer.Permanent(err)` → DLQ on the first failure. A handler panic counts as a failed attempt (recovered and logged with the stack).
- DLQ record: topic `<source topic>.dlq`, same key and value, the original headers plus `dlq-error` (error text), `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset`, `dlq-attempts`. If producing to the DLQ fails, retry with the same backoff (capped at 5s) **until it succeeds or the worker stops**. Never mark a record that is neither applied nor dead-lettered.
- Offsets: `kgo.AutoCommitMarks()`. A record is marked only after `Process` committed (or returned a duplicate), or after the DLQ produce was acknowledged. On revoke, workers for the revoked partitions finish their current record, and then the marks are committed synchronously before the callback returns. On lost partitions, workers stop without committing.
- New groups start at the **earliest** offset (`kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())`): a new consumer must not miss events published before it first joined. (Gateway's broadcast groups will pass their own `AtEnd` option in their slice.)
- Defaults: `MaxPollRecords` 100, per-partition queue of 4 fetch batches, `AttemptTimeout` 30s (ctx deadline for one `Process` call, so a hung handler can't stall its partition forever).
- Tracing: one CONSUMER span `"<topic> process"` per record, with its parent extracted from the record headers through `kafka.HeaderCarrier`, and attributes `messaging.system=kafka`, `messaging.destination.name`, `messaging.kafka.partition`, `messaging.kafka.offset`, `messaging.consumer.group.name`, `event.type`. The handler's ctx carries it. Errors set the span status.
- Shutdown (§9.3): cancelling `Run`'s ctx stops polling, lets each worker finish the record in hand (a worker sleeping in backoff stops at once and leaves its record unmarked), commits marks, leaves the group (`client.Close`), and returns `nil`. All of this must finish within 5s in tests.

## Review Focus

1. **Poison message:** a record whose value isn't an `Envelope` goes to the DLQ on the first try, and the partition moves on to the next record. → `TestWorker_UnparseableGoesToDLQImmediately` (unit), `TestConsumer_PoisonMessageDoesNotBlockPartition` (integration).
2. **Handler keeps failing:** exactly 5 attempts with growing waits, then the DLQ with `dlq-error` and `dlq-attempts: 5`, and meanwhile **other partitions keep flowing**. → `TestWorker_RetriesThenDLQ` (unit), `TestConsumer_StuckPartitionDoesNotBlockOthers` (integration).
3. **Crash after DB commit, before the offset commit:** the record is redelivered and skipped as a duplicate, so the side effect happens once. → `TestConsumer_RedeliveryAfterUncommittedOffsetIsSkipped` (integration).
4. **Rebalance mid-stream** (a second instance joins, then leaves): every event is applied exactly once, and each aggregate's events apply in version order. → `TestConsumer_RebalanceKeepsExactlyOnceAndOrder` (integration).
5. **Shutdown during a retry backoff, or with Kafka down while dead-lettering:** `Run` returns promptly, and the record is not marked, so it is processed again after restart. → `TestWorker_StopDuringBackoffLeavesRecordUnmarked`, `TestWorker_DLQFailureNeverMarks` (unit).

---

### Task 4: Consumer platform

**Files:**
- Create: `platform/inbox/inbox.go`, `platform/inbox/schema.sql` (embedded), `platform/inbox/inbox_integration_test.go`
- Create: `platform/consumer/consumer.go` (group client, poll loop, rebalance callbacks), `platform/consumer/worker.go` (per-partition loop, retry, DLQ, span), `platform/consumer/worker_test.go` (unit, fakes), `platform/consumer/consumer_integration_test.go`
- Create: `platform/pg/pgtest/pgtest.go`
- Modify: `go.mod` / `go.sum` only if a new module is needed (none expected)

**Interfaces:**
- **`platform/pg/pgtest`:** `func Start(t testing.TB) string`. It starts `postgres:17` (same image as compose), waits until the server accepts connections, and returns the DSN. The container is removed when `t` ends. Existing per-package Postgres setups are left as they are (no drive-by refactor).
- **`platform/inbox`:**
  - `//go:embed schema.sql` → `var Schema string` (both tables above, with a comment saying services copy it into a migration verbatim).
  - `type Message struct { ID uuid.UUID; AggregateID string; Version int64 }`.
  - `type Outcome int` with `Applied`, `Duplicate`.
  - `var ErrGap = errors.New("inbox: version gap")`. Returned wrapped as `fmt.Errorf("%w: aggregate %s at %d, got %d", ErrGap, …)`.
  - `func New(pool *pgxpool.Pool, consumer string) *Inbox`.
  - `func (i *Inbox) Process(ctx context.Context, m Message, apply func(ctx context.Context, tx pgx.Tx) error) (Outcome, error)`. In one transaction, in this order: `INSERT INTO processed_messages … ON CONFLICT DO NOTHING` (0 rows → roll back, `Duplicate`); `SELECT last_version … FOR UPDATE` (no row → 0); apply the version rules (duplicate → roll back, `Duplicate`; gap → roll back, `ErrGap`); `apply(ctx, tx)` (error → roll back, return it unchanged); upsert `last_version = m.Version`; commit → `Applied`.
- **`platform/consumer`:**
  - `type Event struct { ID uuid.UUID; Type string; AggregateID string; Version int64; OccurredAt time.Time; Payload []byte; Topic string; Partition int32; Offset int64 }`, decoded from the `Envelope`.
  - `type Handler func(ctx context.Context, tx pgx.Tx, ev Event) error`. It returns `nil` for event types it doesn't care about. Writes go through `tx`.
  - `func Permanent(err error) error` and `func IsPermanent(err error) bool`. `inbox.ErrGap` and envelope decode errors count as permanent.
  - `type Options struct { Group string; Topics []string; MaxAttempts int; MinBackoff, MaxBackoff, AttemptTimeout time.Duration; MaxPollRecords int; ClientOpts []kgo.Opt }`. Zero values take the defaults above. `ClientOpts` is appended last (Gateway's `AtEnd`, test tuning).
  - `func New(brokers []string, in *inbox.Inbox, h Handler, log *slog.Logger, opts Options) (*Consumer, error)`. It builds its client with `kafka.NewClient(brokers, …)` (so DLQ produces get `acks=all` and idempotence) plus `ConsumerGroup`, `ConsumeTopics`, `AutoCommitMarks`, `BlockRebalanceOnPoll`, `OnPartitionsAssigned/Revoked/Lost`, `ConsumeResetOffset(AtStart)`. It errors if `Group` or `Topics` is empty.
  - `func (c *Consumer) Run(ctx context.Context) error`. It blocks until ctx ends, then shuts down as described above and returns `nil`. It returns an error only if the client can't start.
  - Internal seams for unit tests (unexported, in `worker.go`): `type processor interface { Process(ctx, inbox.Message, func(ctx context.Context, tx pgx.Tx) error) (inbox.Outcome, error) }`, `type producer interface { ProduceSync(ctx, ...*kgo.Record) kgo.ProduceResults }`, `type marker func(...*kgo.Record)`, and `func (w *worker) handle(ctx context.Context, rec *kgo.Record)`, which processes one record to its end (applied, duplicate, dead-lettered, or ctx done) and marks it unless ctx ended first. `sleep` is injectable, as in the relay.

- [ ] **Step 1: `pgtest` and inbox schema.** Write `pgtest.Start` and `schema.sql`. Smoke-check by hand: start Postgres, apply `inbox.Schema` → both tables exist.
- [ ] **Step 2: Failing `platform/inbox` integration tests** (`pgtest`, schema applied, consumer `"c1"`):
  - `TestProcess_AppliesInOrder`: versions 1, 2, 3 of aggregate `a` → each `Applied`; `apply` ran 3 times; `aggregate_versions` row `('c1','a',3)`.
  - `TestProcess_SameMessageIDIsDuplicate`: same `ID` twice → second is `Duplicate`, `apply` ran once.
  - `TestProcess_OldVersionIsDuplicate`: apply v1, v2; then a new `ID` with v2 → `Duplicate`, `apply` not called, and that `ID` is **not** in `processed_messages` (rolled back).
  - `TestProcess_GapIsError`: v1 then v3 → `errors.Is(err, inbox.ErrGap)`, `apply` not called, version still 1.
  - `TestProcess_ApplyErrorRollsBackEverything`: `apply` writes a row to a test table and then errors → error returned unchanged; no test row, no inbox row, no version bump; retrying with an `apply` that succeeds → `Applied`.
  - `TestProcess_ConsumersAreIndependent`: the same message for `"c1"` and `"c2"` → both `Applied`.
  Run `go test -tags integration ./platform/inbox/` → FAIL. Implement `inbox.go`. Run → PASS.
- [ ] **Step 3: Failing `platform/consumer` worker unit tests** (`worker_test.go`; fake processor, fake producer, recording marker, recorded sleeps):
  - `TestWorker_AppliesAndMarks`: valid envelope → processor got `{ID, AggregateID, Version}` from it; the handler saw `Event` with `Type`, `Payload`, `Topic`, `Partition`, `Offset`; record marked once.
  - `TestWorker_DuplicateIsMarked`: processor returns `Duplicate` → handler not called, record marked.
  - `TestWorker_UnparseableGoesToDLQImmediately` *(Review Focus 1)*: value `[]byte("not proto")` → processor never called; one DLQ record on `orders.events.dlq` with the same key and value, `dlq-attempts: 1`, `dlq-error` non-empty; record marked.
  - `TestWorker_RetriesThenDLQ` *(Review Focus 2)*: the handler always returns a plain error → 5 processor calls; 4 recorded sleeps, each ≤ its cap (`200ms, 400ms, 800ms, 1.6s`); DLQ headers `dlq-attempts: 5`, `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset` set and the original `traceparent` kept; marked.
  - `TestWorker_PermanentSkipsRetries`: handler returns `consumer.Permanent(err)` → 1 call, then DLQ. Processor returns a wrapped `inbox.ErrGap` → same.
  - `TestWorker_RecoversFromTransientError`: fails twice, then `Applied` → no DLQ, marked once.
  - `TestWorker_PanicCountsAsAttempt`: the handler panics on the first call, then succeeds → `Applied`, marked, no panic escapes.
  - `TestWorker_DLQFailureNeverMarks` *(Review Focus 5)*: permanent error, the producer fails 3 times, then succeeds → 4 produce calls, marked only after the 4th; with ctx cancelled while the producer is failing → `handle` returns and nothing is marked.
  - `TestWorker_StopDuringBackoffLeavesRecordUnmarked` *(Review Focus 5)*: the handler fails; cancel ctx during the first sleep → `handle` returns within 100ms; not marked; no DLQ record.
  - `TestWorker_SpanContinuesTrace`: a record carrying a known `traceparent` → the handler's ctx span has the same trace ID and kind CONSUMER, and its name is `"orders.events process"` (in-memory span recorder).
  Run `go test ./platform/consumer/` → FAIL. Implement `worker.go`. Run → PASS.
- [ ] **Step 4: Failing `platform/consumer` integration tests** (`pgtest` + `kafkatest`; topics `t` (6 partitions) and `t.dlq` created with `kafka.EnsureTopics`; records produced as real `Envelope`s keyed by aggregate ID; the test handler inserts `(aggregate_id, version)` into a test table `applied` in `tx`):
  - `TestConsumer_AppliesEveryEventOnce`: 10 aggregates × 5 versions → within 10s, `applied` has 50 rows, no duplicates, each aggregate's rows in version order (by insert sequence).
  - `TestConsumer_PoisonMessageDoesNotBlockPartition` *(Review Focus 1)*: on one key, produce a garbage value between v1 and v2 → v1 and v2 applied, and `t.dlq` holds exactly the garbage record.
  - `TestConsumer_StuckPartitionDoesNotBlockOthers` *(Review Focus 2)*: the handler always fails for aggregate `stuck` (with `MaxBackoff` 500ms to keep the test short) → events for keys on other partitions are applied while `stuck` is retrying; `stuck`'s event ends up in `t.dlq` with `dlq-attempts: 5`.
  - `TestConsumer_RedeliveryAfterUncommittedOffsetIsSkipped` *(Review Focus 3)*: run a consumer with `ClientOpts` making the autocommit interval 1h; apply 5 events; stop it **without** committing (cancel via a test hook that closes the client without the final commit) → a fresh consumer in the same group gets all 5 again, and `applied` still has exactly 5 rows.
  - `TestConsumer_RebalanceKeepsExactlyOnceAndOrder` *(Review Focus 4)*: start consumer A; produce 20 aggregates × 10 versions in a background loop; start B midway; stop A before the end → `applied` has exactly 200 rows; per aggregate, versions 1..10 in insert order.
  - `TestConsumer_StopIsCleanAndPrompt`: cancel `Run` while events are flowing → returns `nil` within 5s; a new consumer in the same group continues from the committed offsets (no lost events, `applied` complete after it drains).
  Run `go test -tags integration ./platform/consumer/` → FAIL. Implement `consumer.go`: poll with `PollRecords(ctx, MaxPollRecords)`, split `fetches` by partition into each worker's queue, `AllowRebalance()` after each dispatch, and in `OnPartitionsRevoked` stop and wait for those workers, then `CommitMarkedOffsets`. Run → PASS.
- [ ] **Step 5: Verify.** `make test`, `make test-int`, `make lint` → clean. `go test -race ./platform/consumer/ ./platform/inbox/` (with `-tags integration`) → clean. Run `TestConsumer_RebalanceKeepsExactlyOnceAndOrder` 5 times (`-count=5`) → all pass (it's the one most likely to be flaky).
- [ ] **Step 6: Stop for author review.** After approval, commit on branch `slice-2-task-4-consumer`: `feat(platform): kafka consumer with inbox, version checks and DLQ`. Push, open the PR, checks green.
