# Slice 4, Task 2: Gateway `/ws/ops` with a Snapshot

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** an ops user opens `/ws/ops` and gets right away every courier seen in the last 10 minutes (a snapshot). After that, once a second, they get the positions that changed and the `courier.online` / `courier.offline` events. This is the data the `/ops` map (task 3) draws.

**Architecture:** three pieces.
- **Location** gets a new RPC, `ListCouriers`: the latest position of every courier seen within a window, most recent first.
- **The Gateway** gets an `ops` hub. One Redis subscription to `pos.ops` and one Kafka reader of `couriers.events` feed it. Every second it merges what came in (newest position per courier, plus events), encodes it once and hands the same bytes to every ops socket.
- **`/ws/ops`** authenticates like `/ws/courier` (role `ops`). It joins the hub *before* asking Location for the snapshot, so nothing that happens in between is lost. Then it sends the snapshot, then the hub's frames.

```
proto/deliverit/location/v1/location.proto   + rpc ListCouriers
services/location/internal/positions/        store.go + Recent (Lua)   service.go + Recent   rpc.go + ListCouriers
services/gateway/
├── main.go                                  + REDIS_URL, LOCATION_URL; hub, sources, /ws/ops route, metrics
└── internal/
    ├── ops/ (new)
    │   ├── hub.go        Hub: Publish, PublishEvent, Join, Flush, Run; slow subscribers dropped
    │   ├── wire.go       JSON frames: snapshot, update
    │   ├── positions.go  Redis pos.ops → Hub
    │   └── events.go     Kafka couriers.events (no group, from the end) → Hub
    └── api/
        ├── ws_auth.go    bearer subprotocol + role check, shared by both sockets (moved out of courier_ws.go)
        └── ops_ws.go     OpsSocket: snapshot, then hub frames
```

**Tech Stack:** Go 1.26, `github.com/coder/websocket`, go-redis v9 Pub/Sub, franz-go (`kgo`, direct partition consuming without a group), Connect-RPC, buf, testcontainers through `platform/redis/redistest` and `platform/kafka/kafkatest`.

**Spec:** `docs/SPEC.md` §6:
- the `pos.ops` channel (sampled positions of every courier);
- `couriers.events`;
- "Gateway consumes as broadcast… from the latest offset".

Also §7.5 (liveness: suspect at 30s, lost at 90s), §7.6 ("positions are never replayed; only the latest one is sent") and §8 (WebSocket backpressure: "Slow clients are disconnected, not allowed to block the hub"; shutdown closes sockets with "reconnect"). §10 lists `WS /ws/ops  out: all courier positions (sampled), job events`, and §11 the `/ops` map. Earlier work: `docs/superpowers/plans/2026-12-06-slice-3-task-2-courier-ws.md` (the bearer subprotocol, `Sockets`, close codes) and `2026-12-06-slice-3-task-3-fanout-rpcs.md` (`pos.ops` publishing, every 5s per courier).

## Decisions made here

1. **The snapshot comes from a new Location RPC and is the socket's first frame** (author's choice). `ListCouriers` returns couriers seen within `seen_within_seconds` (0 → 600, at most 3600), most recently seen first, at most 5,000. `truncated` says whether some were left out. The Gateway asks for the default 10 minutes. The Gateway never reads Location's Redis keys (Location owns them). It only subscribes to the Pub/Sub channel, which the spec gives it.
2. **`/ws/ops` pushes `courier.online` / `courier.offline` from Kafka now** (author's choice). The Gateway reads `couriers.events` **without a consumer group**, starting at the end of every partition. The spec says "its own consumer group `gateway-<instance-id>` from the latest offset". But a broadcast reader never commits, so a group would only leave one dead group behind per Gateway restart. Direct partition consuming gives the same behaviour without that. Slices 5 and 6 reuse this reader for job and order events.
3. **`GET /v1/ops/snapshot` waits for slice 5** (author's choice). The counts it returns (couriers, jobs, orders) only make sense once jobs exist. Until then the map counts couriers from the socket.
4. **Frames are batched once a second.** `pos.ops` brings ~200 positions/s at 1,000 couriers. The hub keeps only the newest position per courier and sends one `update` frame per second, and only when something changed, or at least every 5 seconds as an empty heartbeat (added after the final review: without it the browser's `now` stops during an outage and every courier stays "live"). Events ride in the same frame. So a burst (1,000 couriers going lost after a Location outage) is one large frame, not 1,000 small ones, and the browser redraws once a second.
5. **The browser decides each courier's colour from `lastSeen` and `now`.** Every frame carries `now` (the Gateway's clock). `lastSeen` is also the Gateway's clock (when it received the point), so the browser needs no clock of its own: age = `now − lastSeen` → live < 30s, suspect < 90s, offline after that. Events are still sent so the map can react the moment Location decides, and so slice 5 can build on them.
6. **Ordering rule for the browser: keep the newest `lastSeen` per courier.** The socket joins the hub before the snapshot is fetched, so the first `update` can repeat what the snapshot already has. An event older than the courier's known `lastSeen` is ignored. This rule goes into `api/websocket.md`.
7. **Backpressure:** each ops socket has a queue of 8 frames (8 seconds). A socket whose queue is full is dropped by the hub and closed with **1013 (try again later)**. The hub never blocks on a socket. (Final review: that is what a client that keeps reading but falls behind gets; one that stops reading altogether blocks the socket's write, which times out after 5s and cuts the connection, so it sees 1006. Documented in `api/websocket.md`.)
8. **If Location is down, the socket still opens.** The snapshot is sent empty with `"complete": false`, and live updates fill the map within 5 seconds. One slow dependency must not take away the live view. If Redis or Kafka is down, the Gateway keeps serving: both clients reconnect by themselves, and no readiness check is added (the Gateway doesn't fail readiness for Order either).
9. **The Gateway keeps its own copies of `"pos.ops"`, `"couriers.events"`, `"courier.online"` and `"courier.offline"`.** depguard forbids importing `services/location`, so a Gateway test pins each literal, as task 1 did with the sim courier IDs.
10. **Ops sockets get their own `Sockets` tracker**, so `gateway.ws.connections` can report `route=courier` and `route=ops` separately. Both trackers are closed on shutdown.

## Global Constraints

- `/ws/ops` uses the same handshake as `/ws/courier`: the token in `Sec-WebSocket-Protocol: bearer, <token>`, checked before the upgrade. 401 for a missing or invalid token, 403 for a role other than `ops`, 403 for a disallowed Origin (`WS_ORIGIN_PATTERNS`). The token is never logged.
- Close codes are the same as `/ws/courier`: 1012 on Gateway shutdown, 4001 when the token expires, ping every 20s with a 10s pong timeout. New: 1013 for a slow client.
- The server sends only JSON text frames. Anything the client sends is read and ignored. The read limit is the same 1,024 bytes.
- Positions are never replayed (§7.6): a reconnecting client gets a fresh snapshot.
- New config: `REDIS_URL` and `LOCATION_URL`, both required. They go in compose, `services/gateway/.env.example` and the Gateway's startup tests.
- Proto changes are additive only (`buf breaking` in CI). Run `make gen` and commit the generated code.
- Commits: no Co-Authored-By trailer or any Claude attribution. Stop for author review before each commit.

## Review Focus

1. **1,000 couriers and a slow ops client** (a browser tab in the background): the hub must keep serving the other sockets, and the slow one must be closed with 1013 within ~8s. Covered by `TestHub_DropsASlowSubscriber`, and checked by hand in Task 5 Step 5.
2. **An update that lands between the snapshot fetch and the first frame** must not be lost. Covered by `TestOpsSocket_JoinsBeforeSnapshot`: the fake Location publishes into the hub during the RPC.
3. **Kafka restarted while the Gateway runs:** the events reader must recover by itself. franz-go retries. Checked by hand in Task 5 Step 5 (`docker compose restart kafka`, then a dropout courier still produces an event on the socket).
4. **Redis restarted while the Gateway runs:** go-redis resubscribes by itself. Checked by hand in Task 5 Step 5. During the outage, the map just stops moving.
5. **Gateway shutdown with ops sockets open:** each one gets 1012 and the Gateway exits within its grace period. Covered by `TestOpsSocket_Closes` (shutdown case).

---

### Task 1: Location `ListCouriers`

**Files:**
- Modify: `proto/deliverit/location/v1/location.proto`, then `make gen` (`gen/deliverit/location/v1/…`)
- Modify: `services/location/internal/positions/store.go`, `service.go`, `model.go`, `rpc.go`
- Test: `services/location/internal/positions/store_integration_test.go`, `service_test.go`, `rpc_test.go`

**Interfaces:**
- Produces (proto):
  ```proto
  // ListCouriers returns the latest position of every courier seen within
  // the last seen_within_seconds, most recently seen first, at most 5000.
  // Couriers seen longer ago are left out, however many there are. Errors:
  // INVALID_ARGUMENT for seen_within_seconds outside 0..3600 (0 means 600);
  // UNAVAILABLE when the store is down.
  rpc ListCouriers(ListCouriersRequest) returns (ListCouriersResponse);
  message ListCouriersRequest { int32 seen_within_seconds = 1; }
  message ListCouriersResponse {
    repeated CourierPosition couriers = 1; // most recently seen first
    bool truncated = 2;                    // more couriers matched than were returned
  }
  ```
- Produces (Go): `Store.Recent(ctx, seenSince time.Time, limit int) ([]Seen, bool, error)`, where `type Seen struct{ Position Position; LastSeen time.Time }`. `Service.Recent(ctx, seenWithin time.Duration) ([]Seen, bool, error)`. Constants `DefaultRecentWindow = 10 * time.Minute`, `MaxRecentWindow = time.Hour`, `MaxRecent = 5000`.

- [ ] **Step 1: Write the failing tests**

`store_integration_test.go`:
- `TestStore_RecentNewestFirstAndWindow`: save couriers A (seen t−20m), B (t−5m) and C (t−1m). `Recent(t−10m, 10)` returns `[C, B]` with exact lat/lng/seq/ts/lastSeen. A is left out. `truncated == false`.
- `TestStore_RecentTruncates`: 3 couriers in the window, `Recent(since, 2)` returns the 2 newest with `truncated == true`.
- `TestStore_RecentSkipsMissingHash`: a member of `couriers:last_seen` without its `courier:<id>` hash is skipped, not an error. (It can't happen through Save, but a half-restored Redis can have it.)

`service_test.go` (fake store):
- `TestRecent_Window`: 0 → since = now−10m. 30m → now−30m. 1h1s and −1s → an error wrapping `ErrInvalid`, and the store is never called. The limit passed is always 5000.

`rpc_test.go`:
- `TestRPC_ListCouriers`: positions come back in the store's order, `truncated` is passed through, and `seen_within_seconds: 4000` gives `CodeInvalidArgument`.

- [ ] **Step 2: Run them and watch them fail**

Run: `go test -tags integration ./services/location/internal/positions/ -run 'Recent|ListCouriers'`
Expected: FAIL to compile (`Recent`, `ListCouriers` undefined).

- [ ] **Step 3: Implement**
- **Proto:** add the RPC and the two messages above (new field numbers only), then run `make gen`.
- **`recentScript`** (Lua, next to `nearbyScript`): `ZREVRANGEBYSCORE LastSeenKey +inf since LIMIT 0 limit+1`. For each ID, `HMGET courier:<id> lat lng seq ts last_seen`; skip rows whose hash is missing. Return the rows plus a truncated flag (more than `limit` IDs).
  - Reading hashes by name inside the script is the same trade-off `nearbyScript` already documents: fine on one Redis, not on Redis Cluster.
  - Parse the rows with the same rules as `parseNearby`. Share a helper if it falls out naturally.
- **`Service.Recent`** validates the window, then calls the store with `now − window` and `MaxRecent`.
- **`Handler.ListCouriers`** maps the request and the response with `toProto`, and errors with `toConnectError`.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `go test -race -tags integration ./services/location/... && make gen-check`
Expected: PASS, and generated code up to date.

- [ ] **Step 5: Commit** (after author review)

```bash
git add proto/deliverit/location/v1/location.proto gen/deliverit/location services/location/internal/positions
git commit -m "feat(location): ListCouriers returns every courier seen recently"
```

---

### Task 2: The `ops` hub and its JSON frames

**Files:**
- Create: `services/gateway/internal/ops/hub.go`, `wire.go`
- Test: `services/gateway/internal/ops/hub_test.go`, `wire_test.go`

**Interfaces:**
- Produces:
  ```go
  type Position struct { CourierID string; Lat, Lng float64; Seq int64; TS, LastSeen time.Time }
  type Event struct { Type, CourierID string; LastSeen time.Time } // Type: EventOnline | EventOffline
  const EventOnline, EventOffline = "courier.online", "courier.offline"

  func NewHub(now func() time.Time, queue int) *Hub       // queue = frames per subscriber (main: 8)
  func (h *Hub) Publish(p Position)                        // keeps the newest LastSeen per courier until Flush
  func (h *Hub) PublishEvent(e Event)
  func (h *Hub) Join() *Sub                                // receives every Flush from now on
  func (h *Hub) Flush()                                    // encode once, offer to each Sub without blocking
  func (h *Hub) Run(ctx context.Context, every time.Duration) // Flush on a ticker until ctx ends
  func (h *Hub) Counts() HubCounts                         // {Subscribers, Dropped int64}

  type Sub struct{ /* … */ }
  func (s *Sub) Frames() <-chan []byte
  func (s *Sub) Dropped() <-chan struct{}                  // closed when the hub drops it (queue full)
  func (s *Sub) Leave()                                    // idempotent

  func SnapshotFrame(now time.Time, ps []Position, complete, truncated bool) ([]byte, error)
  ```
- Wire format (also goes into `api/websocket.md` in Task 5). camelCase, RFC 3339 times with milliseconds, in UTC:
  ```json
  {"type":"snapshot","now":"…","complete":true,"truncated":false,
   "couriers":[{"courierId":"…","lat":50.45,"lng":30.52,"seq":17,"ts":"…","lastSeen":"…"}]}
  {"type":"update","now":"…",
   "couriers":[ …same shape, newest per courier… ],
   "events":[{"type":"courier.offline","courierId":"…","lastSeen":"…"}]}
  ```
  `couriers` and `events` are always present (`[]` when empty), so the browser never checks for null.

- [ ] **Step 1: Write the failing tests**

`wire_test.go`:
- `TestSnapshotFrame_Shape`: decode into `map[string]any` and check the exact keys and values, including `[]` for no couriers and millisecond UTC times.

`hub_test.go` (no goroutines except where named; `Flush` is called by hand):
- `TestHub_KeepsNewestPositionPerCourier`: publish A at lastSeen 1s, then 3s, then 2s, and B once. One `Flush` → one frame with exactly A@3s and B.
- `TestHub_EventsInOrderInTheSameFrame`: two events plus a position → one frame; the events keep publish order.
- `TestHub_NothingToSendNoFrame`: `Flush` with nothing published sends nothing. The frame after it only has what came after the previous Flush.
- `TestHub_SameBytesForEverySubscriber`: two subs get identical frames.
- `TestHub_JoinSeesOnlyLaterFlushes`: a sub that joins after a Flush doesn't get that Flush.
- `TestHub_DropsASlowSubscriber`: queue 2. Sub S never reads; sub F reads. After 3 Flushes: S's `Dropped()` is closed, F got all 3 frames, `Counts() == {Subscribers: 1, Dropped: 1}`, and `Flush` never blocked (the test would hang).
- `TestHub_LeaveIsIdempotent`: Leave twice, then Flush → no panic, Subscribers 0.
- `TestHub_RunFlushesUntilCancelled`: `Run(ctx, 10ms)` delivers a published position; after cancel, Run returns.

- [ ] **Step 2: Run them and watch them fail**

Run: `go test ./services/gateway/internal/ops/`
Expected: FAIL to compile.

- [ ] **Step 3: Implement** `hub.go` and `wire.go`.
- **The lock:** one mutex guards the pending map, the event slice and the subscriber set. `Flush` swaps out the pending data under the lock, encodes outside it, then offers the frame to each subscriber with a non-blocking send.
- **A full queue:** drop that sub (remove it and close `Dropped`), increment `Dropped`, and never close `Frames`, so a reader can't misread a closed channel as an empty frame.
- **Order:** couriers sorted by ID inside a frame, so tests and diffs are stable.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `go test -race -count=20 ./services/gateway/internal/ops/`
Expected: PASS.

- [ ] **Step 5: Commit** (after author review)

```bash
git add services/gateway/internal/ops
git commit -m "feat(gateway): ops hub batches positions and events into one frame a second"
```

---

### Task 3: Sources: Redis `pos.ops` and Kafka `couriers.events`

**Files:**
- Create: `services/gateway/internal/ops/positions.go`, `events.go`
- Test: `services/gateway/internal/ops/sources_test.go` (decoding, unit) and `sources_integration_test.go` (`//go:build integration`, redistest + kafkatest)

**Interfaces:**
- Consumes: `Hub.Publish`, `Hub.PublishEvent` (Task 2).
- Produces:
  ```go
  const PositionsChannel = "pos.ops"           // = Location's positions.OpsChannel
  const EventsTopic = "couriers.events"         // = Location's liveness.TopicCourierEvents
  func RunPositions(ctx context.Context, rdb *redis.Client, h *Hub, log *slog.Logger) error  // returns when ctx ends
  func NewEvents(brokers []string, h *Hub, log *slog.Logger) (*Events, error)
  func (e *Events) Run(ctx context.Context) error   // returns when ctx ends, after closing its client
  func decodePosition(payload []byte) (Position, error)   // protobuf locationv1.CourierPosition
  func decodeEvent(rec *kgo.Record) (Event, bool, error)  // false = a type we don't forward
  ```

- [ ] **Step 1: Write the failing tests**

`sources_test.go`:
- `TestNames_MatchLocation`: pins the literals `"pos.ops"`, `"couriers.events"`, `"courier.online"` and `"courier.offline"`, with a comment naming the Location constants they mirror (depguard keeps us from importing them).
- `TestDecodePosition`: a marshalled `CourierPosition` round-trips into `Position`. Garbage bytes → error.
- `TestDecodeEvent`: an Envelope of type `courier.online` and one of `courier.offline` (each payload marshalled with its proto) → the right `Event`. Type `courier.renamed` → `false, nil`. A bad envelope or a bad payload → error.

`sources_integration_test.go`:
- `TestRunPositions_PublishedPointsReachTheHub`: publish two marshalled positions on `pos.ops` with go-redis. After `Flush`, the sub gets both. A garbage message in between is skipped with a log line and does not stop the loop.
- `TestEvents_StartAtTheEndAndForward`: produce one `courier.offline` record *before* `Run` starts and one *after* it is running. Only the second reaches the hub. This proves "from the latest offset" (and with no group, nothing is committed). It needs a way to know the reader is positioned before producing the second record; the simplest is to poll until `Events` reports the partitions are assigned (an `assigned` channel or a `Ready()` method; pick one and note it in the ledger).

- [ ] **Step 2: Run them and watch them fail**

Run: `go test -tags integration ./services/gateway/internal/ops/`
Expected: FAIL to compile.

- [ ] **Step 3: Implement**
- **`RunPositions`:** `rdb.Subscribe(ctx, PositionsChannel)`, then range over `ps.Channel()` (go-redis reconnects and resubscribes by itself). Decode each message and `Publish` it. A message that doesn't decode is logged at warn and skipped.
- **`Events`:** `platform/kafka.NewClient` with `kgo.ConsumeTopics(EventsTopic)` and `kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd())`, and **no** `kgo.ConsumerGroup`. Loop on `PollFetches(ctx)`. For each record, start a consumer span whose parent comes from the record headers (`kafka.HeaderCarrier`), so the push joins Location's trace (§9). Decode it and `PublishEvent`. A bad record is logged and skipped; there is no DLQ, because nothing is committed and the Gateway is only a reader.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `go test -race -tags integration ./services/gateway/internal/ops/`
Expected: PASS.

- [ ] **Step 5: Commit** (after author review)

```bash
git add services/gateway/internal/ops
git commit -m "feat(gateway): feed the ops hub from pos.ops and couriers.events"
```

---

### Task 4: `/ws/ops`

**Files:**
- Create: `services/gateway/internal/api/ws_auth.go` (moved from `courier_ws.go`), `ops_ws.go`
- Modify: `services/gateway/internal/api/courier_ws.go` (uses the shared auth and ping; no behaviour change)
- Test: `services/gateway/internal/api/ops_ws_test.go` (reuses the helpers in `courier_ws_test.go`: `dial`, `mustDial`, `closeStatus`, `liveIssuer`)

**Interfaces:**
- Consumes: `ops.Hub`, `ops.Sub`, `ops.SnapshotFrame`, `ops.Position` (Task 2); `ListCouriers` (Task 1) through the generated client.
- Produces:
  ```go
  // SnapshotSource is Location's ListCouriers (locationv1connect.LocationServiceClient satisfies it).
  type SnapshotSource interface {
      ListCouriers(context.Context, *locationv1.ListCouriersRequest) (*locationv1.ListCouriersResponse, error)
  }
  type OpsSocketOptions struct {
      OriginPatterns            []string
      PingInterval, PongTimeout time.Duration // defaults 20s, 10s
      SnapshotTimeout           time.Duration // default 2s
  }
  func NewOpsSocketHandler(iss *auth.Issuer, hub *ops.Hub, loc SnapshotSource, sockets *Sockets, log *slog.Logger, opts OpsSocketOptions) *OpsSocket
  func (h *OpsSocket) Open() int64
  // ws_auth.go: authenticateSocket(w, r, iss, role, forbiddenDetail) (identity.Identity, time.Time, bool)
  const StatusTryAgainLater websocket.StatusCode = 1013
  ```

- [ ] **Step 1: Write the failing tests** (a real `ops.Hub`, a fake `SnapshotSource`)
- `TestOpsSocket_RefusesBeforeUpgrade`: table. No subprotocol → 401. Bad token → 401. Courier token → 403. Customer token → 403. Disallowed Origin → 403. None of these reaches the fake Location.
- `TestOpsSocket_SnapshotFirstThenUpdates`: the fake returns 2 couriers. The first frame is `type: snapshot` with both, `complete: true`. Then `hub.Publish` + `hub.Flush` → the next frame is `type: update` with that position.
- `TestOpsSocket_JoinsBeforeSnapshot`: the fake Location, inside `ListCouriers`, publishes position P and calls `hub.Flush()`. The client gets the snapshot, then an update containing P.
- `TestOpsSocket_LocationDownStillOpens`: the fake returns `connect.CodeUnavailable` (or blocks past `SnapshotTimeout`). The snapshot has `couriers: []` and `complete: false`, and updates still flow.
- `TestOpsSocket_Closes`: table, like `TestCourierSocket_Closes`. Shutdown (`sockets.CloseAll`) → 1012. Token expiry → 4001. Slow client (hub queue 1, the client stops reading, several Flushes) → 1013. A client that closes → `Open()` returns to 0.
- `TestOpsSocket_IgnoresClientMessages`: the client sends text → the socket stays open and keeps receiving updates.
- Existing `TestCourierSocket_*` must still pass unchanged after the auth move.

- [ ] **Step 2: Run them and watch them fail**

Run: `go test ./services/gateway/internal/api/ -run 'OpsSocket|CourierSocket'`
Expected: FAIL to compile (`NewOpsSocketHandler` undefined); the courier tests are untouched.

- [ ] **Step 3: Implement**
- **Shared code:** move `bearerFromSubprotocols` and the token/role check into `ws_auth.go`, parameterised by role and the 403 detail ("only ops see the live map"). Make `ping` a function both sockets call.
- **`ServeHTTP`:** authenticate, accept (same `OriginPatterns`, subprotocol `bearer`, read limit 1,024), then:
  1. `sub := hub.Join()`, with `defer sub.Leave()`.
  2. Call `ListCouriers({})` with `SnapshotTimeout`. On error, log at warn (without the token) and use an empty, incomplete snapshot.
  3. Write the snapshot frame.
  4. Loop: write each frame from `sub.Frames()`, until one of these ends the session:
     - `sub.Dropped()` → 1013 "too slow, reconnect";
     - shutdown → 1012;
     - token expiry → 4001;
     - the read loop ending (client closed, or the pong timed out).
- **Writes:** each write uses a 5s timeout context. A failed write ends the session.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `go test -race -count=5 ./services/gateway/internal/api/`
Expected: PASS.

- [ ] **Step 5: Commit** (after author review)

```bash
git add services/gateway/internal/api
git commit -m "feat(gateway): /ws/ops sends a snapshot, then live positions and courier events"
```

---

### Task 5: Wiring, compose, docs, and the real-stack checks

**Files:**
- Modify: `services/gateway/main.go`, `services/gateway/main_test.go`, `services/gateway/main_integration_test.go`, `services/gateway/.env.example`
- Modify: `deploy/compose/docker-compose.yml` (gateway: `REDIS_URL: redis://redis:6379/0`, `LOCATION_URL: http://location:8083`, `depends_on` redis healthy and location started)
- Modify: `api/websocket.md` (a `/ws/ops` section: handshake, frames, the newest-`lastSeen` rule, close codes), `docs/architecture/README.md` (the Gateway row: hub + sources; Location row: `ListCouriers`), `README.md` (slice 4 status line, "watch the ops socket" snippet)

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Write the failing tests**
- `main_test.go`:
  - `startGateway` sets `REDIS_URL` and `LOCATION_URL` (unreachable addresses are fine: both clients connect lazily).
  - `TestGateway_InvalidConfigFails` gains the cases "missing REDIS_URL" and "missing LOCATION_URL".
  - New `TestGateway_OpsSocketIsRouted`: `/ws/ops` without a token → 401 problem+json (proves the route is mounted outside `Authenticate`/`Deadline`).
- `main_integration_test.go`: new `TestGateway_OpsSocketEndToEnd` (redistest + kafkatest + a fake Location Connect server):
  1. Log in as `…d1` (Ops desk) and open `/ws/ops`. The snapshot has the fake's courier.
  2. Publish a `CourierPosition` on `pos.ops` and produce a `courier.offline` envelope on `couriers.events`.
  3. Within 3s an `update` frame has both.

- [ ] **Step 2: Run them and watch them fail**

Run: `go test -tags integration ./services/gateway/`
Expected: FAIL (`/ws/ops` → 404; config cases pass when they should fail).

- [ ] **Step 3: Implement**
- **`settings`:** gains `RedisURL string \`env:"REDIS_URL,required,notEmpty"\`` and `LocationURL string \`env:"LOCATION_URL,required,notEmpty"\``.
- **`serve`:**
  - Build `platform/redis.Connect`, a Location client (a `newLocationClient`, like `newOrderClient`), `ops.NewHub(time.Now, 8)` and `ops.NewEvents`.
  - Start `hub.Run(ctx, time.Second)`, `ops.RunPositions` and `events.Run` in goroutines tied to `ctx`. Wait for them on the way out, after the sockets are closed.
  - Mount `/ws/ops` next to `/ws/courier` in `routes` (same `ws` chain shape, its own `telemetry.Route`).
  - Register `opsSockets.CloseAll` with `RegisterOnShutdown` too.
  - Metrics:
    - `gateway.ws.connections`: one observation per route, with attribute `route` set to `courier` or `ops`;
    - `gateway.ops.dropped`: an observable counter from `hub.Counts().Dropped`.
- **Compose and `.env.example`:** the new variables (local run: `REDIS_URL=redis://localhost:6379/0`, `LOCATION_URL=http://localhost:8083`).
- **Docs** as listed under Files. `api/websocket.md` is the contract task 3 builds the browser side from, so put the full frame examples there.

- [ ] **Step 4: Run everything**

Run: `make lint && make test-int`
Expected: 0 issues; all packages ok.

- [ ] **Step 5: Real-stack checks** (`make up`, then `make sim args="-couriers 100 -scenario courier-dropout -seed 7"`). Open the socket with a small Go program, or `websocat` if installed, as Ops desk:
  1. **The snapshot comes first:** it has ~100 couriers within a second of connecting, `complete: true`.
  2. **Updates are steady:** one `update` per second with ~20 couriers each (100 couriers ÷ 5s).
  3. **Dropout events arrive:** within ~6 minutes, `courier.offline` and `courier.online` events for the dropout couriers (7, 10, 13, 15, 18, 19 with seed 7).
  4. **Location down:** `docker compose stop location`, reconnect → `complete: false`, and updates continue. Start it again.
  5. **Restarts and a slow client:**
     - `docker compose restart redis`: updates stop, then resume without restarting the Gateway.
     - `docker compose restart kafka`: events still arrive after it.
     - A client that stops reading is closed with 1013 within ~10s.
  6. **Shutdown:** `docker compose restart gateway` → the socket gets 1012.
  7. **Metrics:** in Grafana, `gateway_ws_connections{route="ops"}` = 1 while connected.

- [ ] **Step 6: Commit** (after author review)

```bash
git add services/gateway deploy/compose/docker-compose.yml api/websocket.md docs/architecture/README.md README.md docs/superpowers/plans/2026-12-08-slice-4-task-2-ops-socket.md
git commit -m "feat(gateway): wire /ws/ops to Redis, Kafka and Location; document the ops socket"
```

---

## Out of scope

- `GET /v1/ops/snapshot` counts (slice 5, decision 3).
- Job events on `/ws/ops` (slice 5: Dispatch doesn't exist yet).
- The browser side (task 3).
- A limit on how many ops sockets can be open: ops users are few; the hub's per-socket queue already bounds memory at 8 frames each.
