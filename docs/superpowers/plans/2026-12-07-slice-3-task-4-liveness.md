# Slice 3, Task 4 — Courier Liveness and `couriers.events`

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Location reports whether each courier's GPS is arriving. A sweeper marks a courier *suspect* after 30s without GPS and *lost* after 90s. Through a transactional outbox in `location_db`, it emits `courier.offline` (lost) and `courier.online` (first GPS ever, or GPS again after being lost) to the Kafka topic `couriers.events`.

**Architecture:** Redis stays the hot path. The save script only flags what it can see cheaply: a courier whose hash isn't marked `reported` (new, lost, or stored before liveness existed) is added to a `couriers:woke` set. Postgres holds the reported state (`courier_liveness`) and the outbox. Each state change and its event are written in one transaction. A single sweeper (Postgres advisory lock) runs every 2s in two phases:

1. **Woke:** couriers in `couriers:woke` → `live`. `courier.online` is emitted if they were new or `lost`.
2. **Sweep:** couriers that are `live` or `suspect` in Postgres → compare their Redis `last_seen` with now → `suspect` or `lost` (emit `courier.offline`), or back to `live`.

The relay from `platform/outbox` publishes the events. Part A first moves the Postgres half of Order's outbox, and its advisory lock, into `platform/`, so Location (and Dispatch in slice 4) reuse it instead of copying it.

**Spec:** §6 (`couriers.events`, key = courier ID, `courier.online` / `courier.offline`, consumer Dispatch), §7.5 step 5 (suspect 30s / lost 90s, online after lost, through the outbox; Location has a small Postgres DB), §7.5 "Intent vs liveness" (Location reports liveness only; availability is Dispatch's), §8.2 (outbox), timeouts table (30s / 90s).

**Decisions:** memory `slice-3-decisions` (the first GPS point of a courier emits `courier.online`). The ones made in this plan are listed below.

## Decisions made here (review these first)

1. **Extract the outbox's Postgres half to `platform/outbox/pgoutbox`** (Part A), instead of copying Order's 180-line store into Location. Location is the second user and Dispatch will be the third. Cost: one refactor commit that touches Order. Its tests prove nothing changed.
2. **Only the sweeper writes liveness.** The GPS path never touches Postgres: at 1 point per 3s per courier it would be a write per point. The save script just adds the courier to `couriers:woke`, and the sweeper turns that into a transaction. Cost: `courier.online` arrives up to one interval (2s) after the first point.
3. **"Recorded live" is a flag in Redis, not detected by comparing clocks.** The sweeper sets `reported` on the courier hash once Postgres has the courier live. When it marks a courier lost, it removes the flag (atomically, only if `last_seen` is still old), and any point on an unflagged hash wakes the courier. Comparing "gap between points ≥ 90s" would mix the Gateway's and Location's clocks; with skew, a courier could be lost in Postgres but never woken. *(Changed during implementation from a `lost` flag: couriers already in Redis before this deploy had no flag and would never have woken.)*
4. **`suspect` is stored, not emitted.** The spec's events are online and offline only. Suspect → live (GPS back within 90s) emits nothing, because nobody was told the courier was gone.
5. **`aggregate_version` counts emitted events only** (1 = first online, 2 = offline, …). Suspect moves don't bump it, so a consumer never sees a false gap.
6. **No Postgres readiness check in Location.** Ingest and the RPCs don't need Postgres. Failing `/readyz` would take the RPCs out of service for no reason. The sweeper and the relay log and retry.
7. **Long-lost couriers stay in `couriers:geo`** (task 3 left this to task 4). Nearby already filters them by `last_seen`. Removing them adds a race for no benefit at this scale. Revisit if `GEOSEARCH` shows up in latency.
8. **`couriers.events` DLQ:** not created here. A DLQ belongs to its consumer (Dispatch, slice 4).

## Rules

### Part A — `platform/pg.WithLock` and `platform/outbox/pgoutbox` (pure refactor)

- `platform/pg`: `func WithLock(ctx context.Context, pool *pgxpool.Pool, key int64, fn func(ctx context.Context) error) error` and `var ErrLockLost`. This is the body of Order's `Store.WithLock`/`tryLock`, unchanged: session advisory lock on an acquired connection, retried every 500ms, connection pinged every 1s, fn's ctx cancelled with `ErrLockLost` if the ping fails. `platform/outbox.ErrLockLost` becomes `= pg.ErrLockLost` (same value, so the relay is unchanged).
- `platform/outbox/pgoutbox`: `Write(ctx, db Execer, eventID uuid.UUID, topic, key, eventType string, payload []byte) error`, `NewStore(pool *pgxpool.Pool, lockKey int64) *Store` implementing `outbox.Store`, and `type Execer interface { Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) }` (`pgx.Tx` satisfies it).
  - Hand-written SQL: the five queries from `services/order/db/queries/outbox.sql`. Not sqlc, because a platform package has no schema of its own. The package doc states the table it expects (the DDL of Order's `00007_outbox.sql`), and the package's integration test creates exactly that table.
- Order: imports `pgoutbox`. `RelayLockKey` moves to `services/order/main.go`. Delete `services/order/internal/outbox` (store, dbgen, the outbox entry in `sqlc.yaml`; `db/queries/outbox.sql` goes too). The migration stays.
- The store integration test moves from Order to `platform/outbox/pgoutbox` (pgtest + the DDL).

### Part B — liveness

- **Proto** `proto/deliverit/location/v1/events.proto`, header comment like `order/v1/events.proto` (published on `couriers.events`, each wrapped in an `Envelope`):
  - `CourierOnline { string courier_id = 1; google.protobuf.Timestamp last_seen = 2; }`, envelope type `"courier.online"`.
  - `CourierOffline { string courier_id = 1; google.protobuf.Timestamp last_seen = 2; }`, envelope type `"courier.offline"`.
  - `last_seen` = when the Gateway received the courier's latest point.
- **Schema** `services/location/db/migrations` (goose, embedded like Order's):
  - `00001_outbox.sql`: identical DDL to Order's.
  - `00002_courier_liveness.sql`:
    ```sql
    CREATE TABLE courier_liveness (
        courier_id uuid        PRIMARY KEY,
        state      text        NOT NULL CHECK (state IN ('live', 'suspect', 'lost')),
        version    bigint      NOT NULL,  -- events emitted for this courier = Envelope.aggregate_version
        last_seen  timestamptz NOT NULL,  -- as of the latest transition
        changed_at timestamptz NOT NULL
    );
    -- The sweep reads only couriers not yet lost.
    CREATE INDEX courier_liveness_active_idx ON courier_liveness (courier_id) WHERE state <> 'lost';
    ```
  - `services/location/sqlc.yaml` + `db/queries/liveness.sql` → `internal/liveness/dbgen`. Add the `sqlc vet/generate` lines to `make gen`.
- **Redis** (`positions/store.go`, it owns the keys): `WokeKey = "couriers:woke"`.
  - `saveScript`: after the seq check, a courier is **woken** (`SADD WokeKey id`) when its hash has no `reported` field. Return value unchanged.
  - New `RedisStore` methods:
    - `Woken(ctx, limit int) ([]uuid.UUID, error)`: `SRANDMEMBER WokeKey limit`.
    - `MarkReported(ctx, ids []uuid.UUID) error`: sets `reported` on each existing hash (never creates one).
    - `AckWoken(ctx, ids []uuid.UUID) error`: `SREM`.
    - `LastSeen(ctx, ids []uuid.UUID) (map[uuid.UUID]time.Time, error)`: `ZMSCORE`; a missing courier is absent from the map.
    - `MarkLost(ctx, id uuid.UUID, seenBefore time.Time) (bool, error)`: a Lua script that removes `reported` only if the `last_seen` score is still `< seenBefore`. It returns whether it did. This is what makes "GPS arrived just now" win over "sweeper decided lost".
  - `Get` ignores `reported`.
- **Package `services/location/internal/liveness`:**
  - `type State string` with `None` (no row yet), `Live`, `Suspect`, `Lost`. `SuspectAfter = 30 * time.Second`, `LostAfter = positions.LiveWindow` (90s, one rule in one place).
  - `func Classify(age time.Duration) State`: `< 30s` → Live, `< 90s` → Suspect, else Lost.
  - `func Event(from, to State) string`: the event a move emits. `None→Live` and `Lost→Live` → `"courier.online"`; `* → Lost` → `"courier.offline"`; anything else → `""`.
  - `type Transition struct { CourierID uuid.UUID; From, To State; LastSeen, At time.Time }`.
  - Consumer-owned interfaces, both in `sweeper.go`:
    - `Positions` (Redis): `Woken`, `MarkReported`, `AckWoken`, `LastSeen`, `MarkLost`. `*positions.RedisStore` satisfies it.
    - `Store` (Postgres):
      - `States(ctx, ids []uuid.UUID) (map[uuid.UUID]State, error)`: missing = `None`.
      - `Active(ctx) (map[uuid.UUID]State, error)`: every courier that is `live` or `suspect`.
      - `Apply(ctx, t Transition) (applied bool, err error)`: one transaction. It inserts (`From == None`, `ON CONFLICT DO NOTHING`) or updates `WHERE state = From`. If the row changed and `Event(From, To) != ""`, it bumps `version` and writes the outbox row: the envelope with a UUIDv7 `id`, `type`, `occurred_at = At`, `aggregate_id`, `aggregate_version`, and the payload. That's the update-before-outbox ordering rule. If `From` no longer matches → `false`, nothing written.
  - `Sweeper` with `NewSweeper(pos Positions, store Store, pool *pgxpool.Pool, now func() time.Time, log *slog.Logger, opts Options)`. `Options{Interval time.Duration /* 2s */; Batch int /* 500 */}`, with zero meaning the default. `LockKey int64 = 0x6c6f63737731` ("locsw1"). `Run(ctx) error` holds `pg.WithLock(LockKey)` and ticks. `Tick(ctx) error` is exported for tests:
    1. **Woke phase:** `Woken(Batch)`, then `States`, then `LastSeen`. For each courier whose state isn't `Live`: `Apply(From: state, To: Live, LastSeen: seen)`. Then `MarkReported`, then `AckWoken`, only after every `Apply` succeeded. On error, return without acking, so the next tick retries; `Apply` is idempotent through `From`.
    2. **Sweep phase:** `Active`, then `LastSeen`. For each, `to := Classify(now − seen)`; a missing `seen` counts as Lost. Skip if `to == state`. If `to == Lost`: `MarkLost(id, now − LostAfter)`; if it returns false, skip (GPS just arrived). Then `Apply`.
    - The woke phase runs first, so a courier that came back within the tick is not swept as lost on data read before it came back.
  - Logs: Info per emitted event (`courier online` / `courier offline`, `courier_id`). Warn when a tick fails; `Run` continues on the next tick.
  - `Store` implementation `PGStore` in `store.go` (sqlc `dbgen` + `pgoutbox.Write`). Topic constant `TopicCourierEvents = "couriers.events"`.
- **main.go:**
  - `DATABASE_URL` is required by `serve` and `migrate`.
  - New mode `location migrate` (copy of Order's: wait for the DB, `pg.Migrate`).
  - `topics` gains `{couriers.events, 6 partitions, 7d}`.
  - `serve` adds: `pg.Connect`, `kafka.NewClient` (producer), the relay (`pgoutbox.NewStore(pool, RelayLockKey = 0x6c6f63617431 /* "locat1" */)`) and the sweeper. Both run in goroutines, stopped in reverse order like the ingester.
  - No Postgres readiness check (decision 6).
- **Compose:** a `location-migrate` job (same shape as `order-migrate`). `location` gets `DATABASE_URL=postgres://location_svc:location_svc@postgres:5432/location_db?sslmode=disable` and `depends_on` `location-migrate` + `location-kafka-init`. Update the kafka-init comment.

## Steps

### Part A

- [ ] A1. `pg.WithLock` and `pg.ErrLockLost`: move the code. Move Order's lock tests to `platform/pg` (integration): the second holder waits, it takes over after release, and killing the holder's backend (`pg_terminate_backend`) → `ErrLockLost`.
- [ ] A2. `pgoutbox`: move `Write` and `Store` with hand-written SQL. Move the store integration test; it creates the table from the documented DDL.
- [ ] A3. Order uses `pgoutbox`. Delete `internal/outbox`, `db/queries/outbox.sql` and the `sqlc.yaml` entry, then run `make gen`.
  - Expected: `make lint test test-int` is green with no Order test changed except imports. `git grep internal/outbox` finds nothing.
- [ ] A4. Update the `code.md` §2 paths. **Stop for review, then commit** (`refactor(platform): share the Postgres outbox store and advisory lock`).

### Part B

- [ ] B1. `events.proto`, `make gen`, `buf lint`.
- [ ] B2. Migrations, `sqlc.yaml`, `liveness.sql`, `make gen`. Add `location migrate`, then run it against compose Postgres twice.
  - Expected: the second run applies nothing.
- [ ] B3. Redis (`store_integration_test.go`):
  - the first save of a courier → `Woken` has it; a second save → still only once (it's a set); after `AckWoken` → empty;
  - `MarkLost(seenBefore after last_seen)` → true, then the next applied save → woken again and the `lost` flag is gone;
  - `MarkLost(seenBefore ≤ last_seen)` → false, no flag;
  - a stale (seq) point after `MarkLost` → not woken (only applied saves wake);
  - `LastSeen` omits unknown couriers;
  - `Get` still works on a hash with `lost`.
- [ ] B4. `liveness` pure functions: table tests for `Classify` (0, 29.999s, 30s, 89.999s, 90s) and `Event` (every from/to pair).
- [ ] B5. `Sweeper.Tick` with fake `Positions` and `Store` and a fake clock (`sweeper_test.go`):
  - a new courier woken → `Apply(None→Live)` and acked;
  - an already-live courier woken (Redis restart) → no `Apply`, acked;
  - live, seen 31s ago → `Apply(Live→Suspect)`, no `MarkLost`;
  - seen 91s ago → `MarkLost`, then `Apply(Live→Lost)`;
  - `MarkLost` false → no `Apply`;
  - suspect seen 5s ago → `Apply(Suspect→Live)`;
  - lost then woken → `Apply(Lost→Live)`;
  - `Apply` error in the woke phase → not acked and `Tick` returns the error;
  - no `LastSeen` entry → treated as lost.
- [ ] B6. `PGStore` integration (pgtest + migrations):
  - `Apply(None→Live)` → row version 1 and one outbox row, whose envelope has type `courier.online`, aggregate version 1, key = courier ID, and a decoded `CourierOnline` with the given `last_seen`;
  - `Live→Suspect` → state changed, version still 1, no outbox row;
  - `Suspect→Lost` → version 2, `courier.offline`;
  - `Apply` with a `From` that doesn't match → false, nothing written;
  - `None→Live` twice → second false;
  - `States` and `Active` return the right maps.
- [ ] B7. End to end (`liveness/sweeper_integration_test.go`: Redis + Postgres + Kafka, real stores, a fake clock for the sweeper, the relay running):
  - save a point and `Tick` → `couriers.events` gets `courier.online`;
  - advance the clock 95s and `Tick` → `courier.offline`;
  - save a new point and `Tick` → `courier.online`, aggregate versions 1, 2, 3, all keyed by the courier.
- [ ] B8. `main.go` wiring and the compose job. `main_test.go`: serve now needs `DATABASE_URL` (an unreachable one is fine, since `pg.Connect` doesn't dial); the Connect RPC test still passes.
- [ ] B9. Docs:
  - `data.md`: add a `location_db` section (tables), `couriers.events` in topics, the two events, and the liveness state machine (live → suspect → lost → live, with which moves emit);
  - README Location row: "emits `courier.online/offline`";
  - `make lint test test-int`.
- [ ] B10. Manual check with `make up`:
  - send GPS over `/ws/courier` → `courier.online` on `couriers.events` (`kafka-console-consumer` in the kafka container) within ~2s;
  - stop sending → `courier_liveness` shows `suspect` at ~30s and `lost` + `courier.offline` at ~90s;
  - send again → `courier.online`;
  - restart Location in the middle → nothing is emitted twice except by relay redelivery (the same event `id`).
  - **Stop for review, then commit** (`feat(location): courier liveness and couriers.events`).

## Review focus

- **GPS arrives while the sweeper decides lost:** the sweeper read `last_seen` 91s old, then a point lands, then `MarkLost` runs. `MarkLost` must refuse (score no longer old), so no offline is emitted. Test: B3 `MarkLost(seenBefore ≤ last_seen)`.
- **Crash between Redis and Postgres:** `MarkLost` set the flag, then Postgres failed. Next tick: the courier is still active in Postgres and still old, so it's retried. If the courier came back meanwhile, it's woken → Postgres says `live` → no online is emitted, which is correct: no offline was ever emitted either. Events in Postgres always alternate online/offline. Check `Event` never allows online→online.
- **Woke acked too early:** acking before `Apply` succeeded would lose a `courier.online` forever (Dispatch never sees the courier). Test: B5 `Apply` error → not acked.
- **Redis data loss:** every courier looks new, so all are woken. Postgres says live → no events. Couriers missing from Redis `last_seen` → lost after 90s unless their GPS refills it. That's the safe direction.
- **Two Location replicas:** only the advisory-lock holder sweeps; the other blocks in `WithLock`. `Apply`'s `WHERE state = From` is the second safety net. The relay has its own lock key.
- **Scale note:** the sweep phase reads every active courier every 2s, one Postgres query plus one `ZMSCORE`. That's fine for thousands. Past that, batch by key range.

## Out of scope

Dispatch consuming `couriers.events` (slice 4) and its DLQ. Courier intent (`POST /v1/courier/online|offline`, Dispatch). Metrics for liveness counts. Removing lost couriers from `couriers:geo` (decision 7). The fake courier CLI and the "courier goes silent" demo (task 5).
