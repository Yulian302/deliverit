# Slice 3, Task 5: Fake Courier CLI, Smoke Test and Demos

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** close slice 3 so anyone can see it working with one command. A fake courier CLI logs in as a demo courier and streams GPS over the real `/ws/courier`. `make smoke` proves a courier's points are stored, fanned out, de-duplicated and announced (`courier.online`). The README gets slice 3 demos, including the 90-second offline path.

**Architecture:** the CLI is the first piece of the spec's `simulator/` (§12, §13 layout). Like the simulator, it uses **only the public API** (demo login + WebSocket), so it exercises the same path as a real courier app. Slice 4 grows it into the full simulator (many couriers, scenarios). Here it is one courier, moving in a straight line.

```
simulator/
├── cmd/fakecourier/main.go     flags → courier.Run
└── internal/courier/
    ├── route.go                where the courier is at step i (pure, no I/O)
    ├── client.go               login, dial, send, reconnect
    └── *_test.go
```

**Tech stack:** Go, `github.com/coder/websocket` (already used by the Gateway), `net/http`, bash + `curl` + `jq` for the smoke test.

**Spec:** §7.5 (point every 3s: `{lat, lng, seq, ts}`; `seq ≤ last_seq` dropped; fan-out ≤ 1/s; liveness 30s/90s), §12 (simulator uses the public REST + WS API; couriers move in straight lines with jitter, sometimes go silent), §13 (`simulator/` at the repo root; boundaries enforced by depguard), PLANNING slice 3 "Done when: positions stored and fanned out; stale updates dropped". Protocol: `api/websocket.md`.

**Decisions:** memory `slice-3-decisions` (task order: task 5 = fake courier CLI + smoke/README/docs). The ones made in this plan are listed below.

## Decisions made here (review these first)

1. **The CLI lives in `simulator/`, not `tools/` or `scripts/`.** The spec puts the simulator there, and this is its first courier. `tools/` is a separate module of pinned dev tools; `scripts/` is bash. Cost: none now; slice 4 extends it instead of moving it.
2. **The simulator may not import `services/`** (new depguard rule `simulator-uses-public-api`). It may import `gen/` and `platform/`. If it could call service internals, it would stop proving the public API works.
3. **`seq` starts at the current Unix time in milliseconds by default**, not at 1. A real phone keeps its counter. A CLI started twice would restart at 1, and Location would drop every point as stale (`seq ≤ last_seq`), which looks like a bug but is correct behaviour. `-seq` overrides it, and the demo uses that on purpose to show stale points being dropped.
4. **The CLI reconnects on its own.** On close 1012 (Gateway restarting) or a dial error, it waits 1s, 2s, 4s… (max 10s), logs in again if the token expired (close 4001 or HTTP 401), and keeps counting `seq`. A courier app must survive a deploy, and this lets the README demo "restart the Gateway, GPS continues". A 403 (not a courier) stops the CLI: retrying can't fix it.
5. **The smoke test runs the CLI with `go run`.** The e2e CI job gets a `setup-go` step. The alternative, a container image for the CLI, adds a Dockerfile target and compose service for a dev tool. Cost: the e2e job restores the Go cache (~30s), and `make smoke` now needs Go locally (README prerequisites updated).
6. **The smoke test checks `courier.online`, not `courier.offline`.** Offline needs 90s of silence; the smoke test should stay fast. Offline is proven by `TestSweeper_OnlineOfflineOnlineReachKafka` and shown in the README demo. The smoke test uses courier **b2** (Iryna), so it doesn't mix with demos run by hand as b1.
7. **No new Make target for the CLI.** `go run ./simulator/cmd/fakecourier -h` is short and shows the flags. `make sim` is reserved for the slice 4 simulator (spec §14).

## Rules

- `route.go` is pure: no clock, no randomness of its own (jitter comes from a `*rand.Rand` the caller seeds), so tests are exact.
- `client.go` takes `now func() time.Time` and a `sleep func(ctx, d) error`, so reconnect tests don't wait for real time.
- The token is never printed or logged, including in error messages (same rule as the Gateway).
- Ctrl-C closes the socket with 1000 (normal) and exits 0. Every run ends with one summary line: `sent N points, first seq A, last seq B, reconnects R`.
- Every point the CLI sends is printed only with `-v`. By default, one line every 10 points (`sent 10 points, seq …, at lat,lng`).

## Steps

- [ ] 1. **Route.** `simulator/internal/courier/route.go`:
  - `type LatLng struct{ Lat, Lng float64 }`
  - `type Route struct{ Start LatLng; HeadingDeg, SpeedKmh float64; Jitter float64 /* metres */ }`
  - `func (r Route) At(elapsed time.Duration, rnd *rand.Rand) LatLng` moves along the heading using the equirectangular approximation (fine for a few km), then adds uniform jitter in ±`Jitter` metres when `rnd != nil`.

  Tests (`route_test.go`, write first, watch fail):
  - speed 36 km/h, heading 0 (north), 10s → 100 m north: `Lat` grows by 100/111_320 (±1e-7), `Lng` unchanged;
  - heading 90 at lat 50.45 → `Lng` grows by 100/(111_320·cos(50.45°)), `Lat` unchanged;
  - speed 0 → `At` returns `Start` for any elapsed;
  - jitter 5 m with a seeded rand → every point within 5 m (+1e-9) of the jitter-free point, over 1000 draws.

- [ ] 2. **Client.** `simulator/internal/courier/client.go`:
  - `type Config struct{ Gateway string; CourierID string; Every time.Duration; Points int /* 0 = until ctx ends */; FirstSeq int64; Route Route; Seed int64 }`
  - `type Result struct{ Sent int; LastSeq int64; Reconnects int }`
  - `func Run(ctx context.Context, cfg Config, deps Deps) (Result, error)` where `type Deps struct{ HTTP *http.Client; Now func() time.Time; Sleep func(context.Context, time.Duration) error; Log io.Writer }`.
  - Login: `POST {Gateway}/v1/auth/demo-login {"userId": CourierID}` → `.token`. Dial `{ws(s)://Gateway}/ws/courier` with subprotocols `["bearer", token]` and `Origin: http://localhost:3000` (the Gateway's allowed pattern; a non-browser client doesn't need it, but this mirrors the web app).
  - Each tick: frame `{"lat","lng","seq","ts"}` (ts = `Now()` in RFC 3339 with ms). `seq` = `FirstSeq + i`, and it keeps counting across reconnects.
  - Reconnect as in decision 4. Errors that stop the CLI: login 4xx other than 401, handshake 403, ctx done.

  Tests (`client_test.go`, httptest server with a fake `/v1/auth/demo-login` and a `coder/websocket` `/ws/courier`; write first, watch fail):
  - `TestRun_SendsPointsWithBearerSubprotocol`: the server sees subprotocols `bearer, <token>`; 3 frames arrive with `seq` = FirstSeq, +1, +2 and positions from `Route.At`; `Result{Sent: 3}`.
  - `TestRun_ReconnectsAfter1012AndKeepsSeq`: the server closes with 1012 after 2 frames → the client redials; the frames after the reconnect continue at FirstSeq+2; `Reconnects == 1`.
  - `TestRun_LogsInAgainAfter4001`: the server closes with 4001 → a second login call, then the stream continues.
  - `TestRun_StopsOn403`: handshake 403 → `Run` returns an error naming 403, no retry (one handshake seen).
  - `TestRun_NeverPrintsTheToken`: run the 4001 case with `Log` captured → the output doesn't contain the token.
  - `TestRun_CtxCancelClosesNormally`: cancel ctx → the server sees close status 1000; `Run` returns `nil`.

- [ ] 3. **Command.** `simulator/cmd/fakecourier/main.go`. Flags with defaults:
  - `-gateway http://localhost:8080`
  - `-courier 0193a1b1-0000-7000-8000-0000000000b1` (Andrii)
  - `-from 50.4501,30.5234`, `-heading 45`, `-speed 25` (km/h), `-jitter 3` (m)
  - `-every 3s`, `-points 0`, `-seq 0` (0 = Unix ms now), `-seed 0` (0 = random), `-v`

  `signal.NotifyContext` for Ctrl-C. Exit 1 with the error on failure. No test of its own: it only parses flags into `Config`, and the smoke test runs it.

- [ ] 4. **Boundary.** `.golangci.yml`: rule `simulator-uses-public-api` (files `**/simulator/**`, deny `github.com/Yulian302/deliverit/services`). Prove it once: a temporary import of `services/location/internal/positions` in `main.go` → `make lint` fails with the rule's message; remove it.

- [ ] 5. **Smoke test.** New step 8 in `scripts/smoke.sh`, "Courier GPS: stored, fanned out, de-duplicated, announced", with courier b2 (`0193a1b1-0000-7000-8000-0000000000b2`):
  1. Start a subscriber in the background: `docker compose … exec -T redis redis-cli SUBSCRIBE pos.courier.<b2>` with `timeout 15`, output to `$tmp/pubsub`.
  2. `go run ./simulator/cmd/fakecourier -gateway "$GATEWAY" -courier <b2> -points 3 -every 1s` → exits 0.
  3. `GetPosition` on `localhost:8083` (Connect JSON, like the Payment check) within 10s → `position.seq` equals the CLI's last seq (the `last seq` from the CLI's summary line).
  4. `NearbyCouriers` at the CLI's start point, `radiusM: 1000` → contains b2.
  5. Run the CLI again with `-seq 1 -points 1` (a stale point) → after 3s, `GetPosition` still has the seq from 3.
  6. `$tmp/pubsub` has at least one `message` for the channel.
  7. `couriers.events` has a record with key b2 and header `event-type:courier.online` within 10s (the sweeper ticks every 2s).

  Update the header comment's numbered list (item 8). `LOCATION=${LOCATION_URL:-http://localhost:8083}` next to `PAYMENT`.

  CI: `.github/workflows/ci.yml` job `e2e` gets the same `actions/setup-go` step (pinned SHA, `go-version-file: go.mod`) as the other jobs, before `make smoke`.

- [ ] 6. **README and docs.**
  - Milestones: slice 3 "✅ Done". Status paragraph at the top: slices 1–3 done, one sentence on courier GPS (live positions, nearby search, online/offline events).
  - New "### Slice 3: courier location" section in the same shape as slice 2: what it does (4–6 bullets: WS with bearer subprotocol, `courier.gps` → Location with the seq check, Redis GEO + Pub/Sub fan-out, `NearbyCouriers` / `GetPosition`, liveness → `couriers.events` through Location's own outbox), then **Demos**:
    1. Stream GPS: `go run ./simulator/cmd/fakecourier` → `courier.online` in Kafka UI (topic `couriers.events`); `GetPosition` and `NearbyCouriers` curls on :8083.
    2. Watch the fan-out: `docker compose … exec redis redis-cli SUBSCRIBE pos.courier.<b1>` while the CLI runs (one message a second at most, even if points come faster: run with `-every 300ms`).
    3. Stale points are dropped: `-seq 1 -points 1` → `GetPosition` doesn't change.
    4. Go silent: Ctrl-C, wait ~90s → `courier.offline`; start it again → `courier.online` (versions 1, 2, 3 in the record's envelope).
    5. Gateway restart: `docker compose … restart gateway` while the CLI runs → it prints a reconnect and keeps going; GPS continues.
  - `make smoke` paragraph in Quick start: add the courier part. Prerequisites: Go is now needed for `make smoke`.
  - Repository layout: a `simulator/` row ("Fake courier CLI using only the public API; grows into the load simulator in slice 4"). `scripts/` row unchanged.
  - `docs/architecture/README.md`: the modules table gets `simulator` (one row). No diagram changes: the CLI is a client, shown as the Courier actor already.

- [ ] 7. **Verify.** `make lint`, `make test`, `make test-int`, `make up && make smoke` (twice in a row: the second run must also pass, which proves decision 3 and that the smoke test doesn't depend on a fresh stack). Then demo 4 by hand (offline after ~90s). Stop for review before committing.

## Review focus

- **Running the smoke test twice:** b2 is already live from the first run, so no new `courier.online` is written. Step 5.7 must accept the record from the earlier run (topic read from the start), and step 5.3 must compare against *this* run's seq. Covered by running `make smoke` twice in step 7.
- **Token in output:** login errors that echo the response body or the request (e.g. `%v` of a handshake response) could print the token. Covered by `TestRun_NeverPrintsTheToken`. Also check the `-v` output by eye.
- **Clock-based `seq` and a clock going backwards:** two runs within the same millisecond, or NTP stepping the clock back, give a `seq` at or below the stored one, and the points are dropped. Acceptable for a dev tool. The summary line prints the first seq, so it's visible. Don't fix it, but say so in the `-seq` flag's help.
- **The subscriber racing the CLI:** if `redis-cli SUBSCRIBE` isn't listening before the first point, the smoke test misses messages. Start it first and wait until `$tmp/pubsub` shows the `subscribe` confirmation line.
- **Jitter crossing the 200 ms rate limit:** not related (jitter is in space, not time). But `-every` below 200ms means the Gateway drops points (`rate`). The flag's help says so. The fan-out demo uses 300ms.

## Out of scope

Many couriers, scenarios (`steady`, `courier-dropout`, …), offers and the ops map (slice 4). `/ws/track/{orderId}` (with the customer web app). `POST /v1/courier/online|offline` (Dispatch). Metrics exported by the simulator (spec §12, slice 4). A container image for the CLI.
