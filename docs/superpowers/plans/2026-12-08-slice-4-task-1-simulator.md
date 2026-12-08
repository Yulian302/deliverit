# Slice 4, Task 1: Courier Simulator (`make sim`)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `make sim` starts 100 simulated couriers (up to 1,000 with a flag) that log in through the public API, drive around Kyiv and stream GPS. The `courier-dropout` scenario makes some of them go silent long enough to be marked offline and then come back. The simulator's own numbers (points sent, couriers connected or silent, errors) go to Grafana.

**Architecture:** each simulated courier is the slice 3 fake courier (`courier.Run`) with three small additions: a bounding box (couriers bounce off its edges, so they stay in the city), a `Silent` schedule (it closes its socket and stays quiet), and an event hook (so someone can count what it does). A new `fleet` package starts N of them, staggered and with different routes, and feeds their events into OTel metrics. The Gateway accepts a fixed range of 1,000 generated courier IDs, so the simulator logs in with the same `/v1/auth/demo-login` call as anyone else.

```
services/gateway/internal/auth/users.go   + generated sim couriers (FindUser only)
simulator/
├── cmd/sim/main.go                        flags → fleet.Run   (new)
├── cmd/fakecourier/main.go                unchanged
└── internal/
    ├── courier/  route.go  + Box (bounce)   client.go  + Silent, OnEvent
    └── fleet/    (new)
        ├── fleet.go      Config, Run: start N couriers, stagger, print totals
        ├── scenario.go   steady | courier-dropout, the silence schedule
        ├── ids.go        CourierID(n): same format as the Gateway's
        └── stats.go      events → OTel instruments + totals for the console
```

**Tech Stack:** Go 1.26, `github.com/coder/websocket`, `math/rand/v2`, OpenTelemetry metrics API (`go.opentelemetry.io/otel/metric`) through `platform/telemetry`, `sdkmetric.ManualReader` in tests.

**Spec:** `docs/SPEC.md` §12 (the simulator uses the same public REST + WS API; couriers send GPS every 3s, move in straight lines with jitter, sometimes go silent; scenarios `steady` and `courier-dropout`; exports its own metrics), §14.1–2 (`make sim` starts it; steady load is 500 couriers), §7.5 (liveness: suspect at 30s, lost at 90s). Earlier work: `docs/superpowers/plans/2026-12-08-slice-3-task-5-fake-courier.md` (`courier.Run`, its reconnect rules and its tests).

## Slice 4 task split (review this first)

| # | Task | Done when |
|---|---|---|
| **1** | **Courier simulator (this plan)** | `make sim` runs 100 couriers; `-couriers 500` holds; dropout couriers go offline and come back; metrics are in Grafana |
| 2 | Gateway `/ws/ops` + an initial snapshot for the ops map | an ops user's socket receives `pos.ops` positions and online/offline events |
| 3 | `web/`: Next.js app with `/login` and `/ops` (MapLibre map coloured by last-seen), added to `make up` and CI | the map shows the simulator's couriers moving |
| 4 | README slice 4 section, demos, architecture docs | the demos work as written |

Restaurants and customers in the simulator wait for the slices that give them something to do (Dispatch in slice 5, restaurant flow in slice 6). The snapshot question (what the map shows when it opens) is decided in task 2.

## Decisions made here

1. **Logins: 1,000 generated demo couriers** (author's choice). IDs are `0193a1b1-0000-7000-8001-%012d` for n = 1…1000 (decimal digits are valid hex, and `8001` keeps the UUID variant valid). Names are `Sim courier 0001`. `FindUser` accepts them; `DemoUsers()` does **not** list them, so the future `/login` page doesn't show 1,000 rows. The simulator may not import `services/` (depguard), so it has its own copy of the format, and both sides pin the same literal IDs in a test.
2. **Default 100 couriers, `-couriers` up to 1000** (author's choice). Task 1 runs 500 once by hand (Step 6.4).
3. **Metrics go over OTLP to otel-lgtm through `platform/telemetry`** (author's choice). Service name `simulator`, endpoint flag `-otlp` (default `localhost:4317`, empty turns it off). Every 10s the simulator also prints a totals line, so you don't need Grafana to see that it's working.
4. **Silent means the socket is closed (1001, going away)**, not left open with nothing sent. A phone that loses signal does both, and Location only looks at points, so liveness behaves the same either way. Closing is simpler and doesn't depend on the Gateway's idle handling. While silent, the route keeps moving (position is computed from wall time) and `seq` resumes at the next number, like a phone that lost signal for a while.
5. **Dropout schedule:** a `courier-dropout` courier (20% of them) goes silent for 2 minutes once every 4 minutes, first at a random point between 30s and 4m after it starts. 2 minutes is longer than the 90s lost threshold, so each silence produces `courier.offline` and then `courier.online`. `steady` has no silences.
6. **The city is a box, and couriers bounce off its edges** (Kyiv: `50.40,30.42` to `50.50,30.64`, about 11 × 16 km). A straight line at 25 km/h leaves the city in under 20 minutes; bouncing keeps "straight lines" (spec §12) and stays a pure function of time. `fakecourier` passes no box and is unchanged.
7. **Starts are staggered** over `-ramp` (default: one `-every`, so 3s). Otherwise 100 logins hit the Gateway at once, and every courier sends in the same instant every 3 seconds.
8. **The simulator runs on the host with `go run`, not in compose.** It is a tool you start and stop against a running stack. `make sim args="-couriers 500"` passes flags, like `make logs svc=order`.
9. **No CI job for the simulator in this task.** The unit tests cover it; running 100 couriers in the e2e job would add time for little extra proof. The full-run check comes with slice 8's load tests.

## Global Constraints

- The simulator uses only the public API: `POST /v1/auth/demo-login` and `/ws/courier` with the `bearer, <token>` subprotocol. No imports from `services/` (depguard `simulator-uses-public-api`).
- Tokens are never printed or logged.
- GPS point format and timing as in slice 3: `{lat, lng, seq, ts}`, default every 3s, the Gateway drops points under 200ms apart; `-every` must be ≥ 500ms.
- `-couriers` must be 1…1000.
- Ctrl-C (or `-duration` ending) closes every socket with 1000 and exits 0; metrics are flushed before exit.
- Commits: no Co-Authored-By trailer or any Claude attribution. Stop for author review before each commit.

## Review Focus

1. **Gateway restart with 100+ couriers connected:** all of them get 1012 and reconnect. Expected: every courier is back within ~15s, `connected` returns to N, no courier gives up. (Their backoffs all start at 1s; if this causes a login storm, note it as a finding, don't add jitter unasked.) Checked by hand in Step 6.5.
2. **Ctrl-C with 500 couriers:** expected exit 0 within ~3s, every socket closed with 1000, final totals printed. Checked by hand in Step 6.4.
3. **Collector not running (`make up` without Grafana, or `-otlp` pointing nowhere):** the simulator must still run; export errors may be logged but must not stop it. `platform/telemetry.Setup` doesn't dial, so this should hold; Step 6.3 checks it.
4. **A courier that can't log in** (wrong ID format, or the Gateway built before this task): the courier stops, an error is counted and printed once with its number, and the other couriers keep going. Tested in `TestRun_KeepsGoingWhenACourierFails`.
5. **Token expiry during a silence:** a courier that comes back after its token expired gets 401 at the handshake and logs in again (existing slice 3 path). Covered by `TestRun_LogsInAgainAfter4001` and the 401 branch; no new test.

---

### Task 1: Generated sim couriers in the Gateway

**Files:**
- Modify: `services/gateway/internal/auth/users.go`
- Test: `services/gateway/internal/auth/auth_test.go`

**Interfaces:**
- Produces: `auth.SimCouriers = 1000`, `auth.SimCourierID(n int) string`; `FindUser` accepts those IDs. The simulator's `fleet.CourierID` (Task 4) produces the same strings.

- [ ] **Step 1: Write the failing tests**

```go
func TestFindUser_SimCouriers(t *testing.T) {
	for _, tc := range []struct {
		id   string
		ok   bool
		name string
	}{
		{"0193a1b1-0000-7000-8001-000000000001", true, "Sim courier 0001"},
		{"0193a1b1-0000-7000-8001-000000001000", true, "Sim courier 1000"},
		{"0193a1b1-0000-7000-8001-000000000000", false, ""}, // 0 is not a courier
		{"0193a1b1-0000-7000-8001-000000001001", false, ""}, // past SimCouriers
		{"0193a1b1-0000-7000-8001-00000000000a", false, ""}, // not decimal
		{"0193a1b1-0000-7000-8001-0000000001", false, ""},   // too short
	} {
		u, ok := auth.FindUser(tc.id)
		// want: ok == tc.ok; when ok: u.ID == tc.id, u.Name == tc.name,
		// u.Role == identity.RoleCourier, u.RestaurantID == ""
	}
}

func TestSimCourierID(t *testing.T) {
	// auth.SimCourierID(1)    == "0193a1b1-0000-7000-8001-000000000001"
	// auth.SimCourierID(1000) == "0193a1b1-0000-7000-8001-000000001000"
	// uuid.Parse succeeds for both
}

func TestDemoUsers_DoesNotListSimCouriers(t *testing.T) {
	// no u in auth.DemoUsers() has the prefix "0193a1b1-0000-7000-8001-"
}
```

- [ ] **Step 2: Run them to verify they fail**

Run: `go test ./services/gateway/internal/auth/ -run 'SimCourier|DemoUsers_DoesNot'`
Expected: FAIL, `undefined: auth.SimCourierID`

- [ ] **Step 3: Implement in `users.go`**

`const SimCouriers = 1000`, `func SimCourierID(n int) string` (`fmt.Sprintf("0193a1b1-0000-7000-8001-%012d", n)`), and at the end of `FindUser`, after the fixed list: if the ID has the prefix, parse the 12-character tail as a decimal `n`, and accept it only if `1 ≤ n ≤ SimCouriers` and `SimCourierID(n) == id` (that rejects other lengths and non-canonical forms). Extend the comment above `demoUsers` with the `8001` = generated sim couriers rule.

- [ ] **Step 4: Run the package tests**

Run: `go test -race ./services/gateway/...`
Expected: PASS (the existing `FindUser` tests still pass)

- [ ] **Step 5: Stop for review, then commit**

```bash
git add services/gateway/internal/auth/
git commit -m "feat(gateway): 1,000 generated demo couriers for the simulator"
```

---

### Task 2: Courier bounces inside a box

**Files:**
- Modify: `simulator/internal/courier/route.go`
- Test: `simulator/internal/courier/route_test.go`

**Interfaces:**
- Produces: `type Box struct{ Min, Max LatLng }` (Min = south-west corner); `Route.Box *Box` (nil = no box, as today).

- [ ] **Step 1: Write the failing tests**

```go
func TestRoute_StaysInsideBox(t *testing.T) {
	box := &Box{Min: LatLng{50.40, 30.42}, Max: LatLng{50.50, 30.64}}
	r := Route{Start: LatLng{50.45, 30.52}, HeadingDeg: 37, SpeedKmh: 120, Box: box}
	// for every minute from 0 to 600: p := r.At(m*time.Minute, nil);
	// box.Min.Lat <= p.Lat <= box.Max.Lat and the same for Lng
}

func TestRoute_BouncesOffTheTopEdge(t *testing.T) {
	box := &Box{Min: LatLng{50.40, 30.42}, Max: LatLng{50.50, 30.64}}
	r := Route{Start: LatLng{50.49, 30.52}, HeadingDeg: 0, SpeedKmh: 36, Box: box}
	// 36 km/h = 10 m/s. The edge is ~1113 m north of the start.
	// At 100s (1000 m): Lat ≈ 50.49 + 1000/111320, rising.
	// At 150s (1500 m, ~387 m past the edge): Lat ≈ 50.50 - 387/111320, within 1e-6.
	// Lng is unchanged throughout.
}

func TestRoute_NilBoxIsUnchanged(t *testing.T) {
	// with Box nil, At gives the same point as before for heading 0,
	// 36 km/h, 10s (the existing north test's numbers)
}
```

`At` already accepts a nil `*rand.Rand` when Jitter is 0; if it doesn't, pass a seeded one with Jitter 0.

- [ ] **Step 2: Run them to verify they fail**

Run: `go test ./simulator/internal/courier/ -run 'Route_'`
Expected: FAIL, `unknown field Box`

- [ ] **Step 3: Implement the fold in `Route.At`**

After computing the unbounded point and before adding jitter, fold each axis into the box. The fold is a mirror ("billiard") reflection, so it needs no state:

```go
// fold reflects x back into [lo, hi] as if it bounced off both ends.
func fold(x, lo, hi float64) float64 {
	w := hi - lo
	d := math.Mod(x-lo, 2*w)
	if d < 0 {
		d += 2 * w
	}
	if d > w {
		d = 2*w - d
	}
	return lo + d
}
```

Jitter is added after the fold, so a point may sit a few metres outside the box. That's fine (it's GPS noise).

- [ ] **Step 4: Run the package tests**

Run: `go test -race ./simulator/internal/courier/`
Expected: PASS

(Commit together with Task 3; both change the courier package.)

---

### Task 3: Courier `Silent` schedule and event hook

**Files:**
- Modify: `simulator/internal/courier/client.go`
- Test: `simulator/internal/courier/client_test.go`

**Interfaces:**
- Consumes: Task 2's `Route.Box`.
- Produces:
  - `Config.Silent func(now time.Time) bool`: nil = never silent.
  - `Deps.OnEvent func(Event)`: nil = no-op. Called from the courier's own goroutine.
  - `type Event int` with constants `EventConnected`, `EventDisconnected`, `EventPointSent`, `EventError`, `EventSilent`, `EventResumed`.
  - Rules: every `EventConnected` is followed by exactly one `EventDisconnected` (whatever ends the socket). `EventError` fires once for each failed attempt: a refused or failed login, a failed handshake, and a socket the Gateway closed or that broke. A silence closing the socket is not an error; nor is the run ending.

- [ ] **Step 1: Write the failing tests** (reuse the file's fake gateway and `fakeTime`)

```go
func TestRun_GoesSilentAndComesBack(t *testing.T) {
	// cfg := config(g, 6); cfg.Every = time.Second
	// Silent(now) is true for now in [t0+2s, t0+5s), t0 = clock start.
	// Collect events with OnEvent.
	// want:
	//   - 6 frames, seq FirstSeq..FirstSeq+5 with no gaps (nothing is sent
	//     while silent, and seq resumes at the next number)
	//   - logins == 1 (the token is kept), dials == 2
	//   - the first socket ended with close code 1001 (record it in the
	//     fake gateway's handler if it isn't recorded yet)
	//   - events in order: Connected, PointSent, PointSent, Silent,
	//     Disconnected, Resumed, Connected, PointSent ×4, Disconnected
	//   - no EventError
	//   - the first point after the silence is sent at or after t0+5s
}

func TestRun_EventsForRefusedLogin(t *testing.T) {
	// the fake gateway refuses login with 404; OnEvent records
	// exactly [EventError] and Run returns an error
}

func TestRun_EventsAfter1012(t *testing.T) {
	// reuse closeAfter(3, 1012): events contain Connected, ..., Error,
	// Disconnected (order: Disconnected then Error, or Error then
	// Disconnected: pick one, document it, assert it), Connected, ...
	// count(Connected) == count(Disconnected)
}
```

- [ ] **Step 2: Run them to verify they fail**

Run: `go test ./simulator/internal/courier/ -run 'Silent|Events'`
Expected: FAIL, `unknown field Silent` / `OnEvent`

- [ ] **Step 3: Implement**

- `runner.emit(e Event)` calls `d.OnEvent` when it is set.
- In `stream`, before each `send`: if `cfg.Silent != nil && cfg.Silent(d.Now())`, close with `websocket.StatusGoingAway, "silent"` and return a sentinel `errSilent`.
- In `Run`, on `errSilent`: emit `EventSilent`, wait in steps of `cfg.Every` with `d.Sleep` until `Silent(d.Now())` is false (return nil if ctx ends), emit `EventResumed`, reset the backoff to 1s, and reconnect without sleeping. Keep the token.
- The summary line and `Result` stay as they are. A silence counts as a reconnect in `Result.Reconnects`; say so in the `Result` comment.
- `fakecourier` sets neither field and doesn't change.

- [ ] **Step 4: Run the package tests, including the existing reconnect tests**

Run: `go test -race -count=5 ./simulator/internal/courier/`
Expected: PASS all 5 times

- [ ] **Step 5: Stop for review, then commit Tasks 2 and 3**

```bash
git add simulator/internal/courier/
git commit -m "feat(simulator): courier bounces inside a box, can go silent, reports events"
```

---

### Task 4: `fleet`: many couriers, scenarios, metrics

**Files:**
- Create: `simulator/internal/fleet/ids.go`, `scenario.go`, `stats.go`, `fleet.go`
- Test: `simulator/internal/fleet/ids_test.go`, `scenario_test.go`, `stats_test.go`, `fleet_test.go`

**Interfaces:**
- Consumes: `courier.Run`, `courier.Config` (`Route.Box`, `Silent`), `courier.Deps` (`OnEvent`), `courier.Event*`.
- Produces:

```go
const MaxCouriers = 1000
func CourierID(n int) string // same strings as auth.SimCourierID

var Kyiv = courier.Box{Min: courier.LatLng{Lat: 50.40, Lng: 30.42}, Max: courier.LatLng{Lat: 50.50, Lng: 30.64}}

type Dropout struct {
	Share   float64       // fraction of couriers that go silent; 0 = none
	Cycle   time.Duration // one silence per cycle
	Silence time.Duration // how long each silence lasts
}
func Scenario(name string) (Dropout, error) // "steady" | "courier-dropout"
func silentSchedule(t0 time.Time, offset, cycle, silence time.Duration) func(time.Time) bool

type Totals struct{ Connected, Silent, Sent, Errors, Connects int64 }
type Stats struct{ /* OTel instruments + atomic totals */ }
func NewStats(m metric.Meter) (*Stats, error)
func (s *Stats) Observe(e courier.Event)
func (s *Stats) Totals() Totals

type Config struct {
	Gateway  string
	Couriers int           // 1..MaxCouriers
	Every    time.Duration // ≥ 500ms
	SpeedKmh float64       // average; each courier gets ±20%
	Jitter   float64       // metres
	Box      courier.Box
	Ramp     time.Duration // starts are spread over this; 0 = Every
	Dropout  Dropout
	Duration time.Duration // 0 = until ctx ends
	Seed     uint64
}
func (c Config) Validate() error

type Deps struct {
	RunCourier func(context.Context, courier.Config, courier.Deps) (courier.Result, error) // courier.Run in main
	Courier    courier.Deps  // HTTP, Now, Sleep; Log and OnEvent are set by Run
	Stats      *Stats
	Log        io.Writer     // totals every TotalsEvery, failures, the final totals
}
const TotalsEvery = 10 * time.Second
func Run(ctx context.Context, cfg Config, d Deps) error
```

- [ ] **Step 1: Write the failing tests**

```go
// ids_test.go
func TestCourierID_MatchesTheGateway(t *testing.T) {
	// CourierID(1)    == "0193a1b1-0000-7000-8001-000000000001"
	// CourierID(1000) == "0193a1b1-0000-7000-8001-000000001000"
	// (the Gateway's TestSimCourierID pins the same strings)
}

// scenario_test.go
func TestScenario(t *testing.T) {
	// "steady" → Dropout{} ; "courier-dropout" → {Share: 0.2, Cycle: 4m, Silence: 2m}
	// "chaos" → error whose message lists "steady, courier-dropout"
}
func TestSilentSchedule(t *testing.T) {
	// offset 60s, cycle 4m, silence 2m, elapsed → silent:
	// 59s false, 60s true, 179s true, 180s false, 299s false, 300s true
}

// stats_test.go (sdkmetric.NewManualReader + NewMeterProvider)
func TestStats_CountsEvents(t *testing.T) {
	// Observe: Connected, PointSent ×3, Silent, Disconnected, Resumed,
	//          Connected, Error
	// Totals() == {Connected: 1, Silent: 0, Sent: 3, Errors: 1, Connects: 2}
	// collected metrics: sim.points.sent = 3, sim.connects = 2,
	//   sim.errors = 1, sim.couriers.connected = 1, sim.couriers.silent = 0
}

// fleet_test.go: RunCourier is a fake that records each courier.Config and
// the time it was called (from a fake clock), then blocks until ctx ends.
func TestRun_StartsEveryCourierWithItsOwnIDAndRoute(t *testing.T) {
	// Couriers 5: IDs are CourierID(1..5); every Route.Start is inside Box;
	// Route.Box == &cfg.Box; headings are not all equal; SpeedKmh within ±20%;
	// FirstSeq > 0; Every == cfg.Every
}
func TestRun_SpreadsStartsOverRamp(t *testing.T) {
	// Couriers 4, Ramp 4s: courier i starts at t0 + (i-1)s
}
func TestRun_SteadyHasNoSilence(t *testing.T) {
	// every recorded Config.Silent is nil
}
func TestRun_DropoutSilencesAboutTheShare(t *testing.T) {
	// Couriers 200, Seed 1, courier-dropout: the count with Silent != nil
	// is between 25 and 55
}
func TestRun_KeepsGoingWhenACourierFails(t *testing.T) {
	// the fake returns an error at once for courier 2; Run still waits for
	// ctx; the log has one line naming courier 2 and the error; Run returns nil
}
func TestRun_StopsAfterDuration(t *testing.T) {
	// Duration 5s with the fake clock: Run returns nil and every courier's
	// ctx is done
}
func TestConfig_Validate(t *testing.T) {
	// Couriers 0 and 1001 → error; Every 499ms → error; a valid config → nil
}
```

- [ ] **Step 2: Run them to verify they fail**

Run: `go test ./simulator/internal/fleet/`
Expected: FAIL, the package doesn't exist yet

- [ ] **Step 3: Implement**

- Each courier n has its own `rand.New(rand.NewPCG(cfg.Seed, uint64(n)))`. It picks the start (uniform in the box), heading (0–360), speed (`SpeedKmh` × 0.8–1.2), its jitter seed, whether it drops out (`< Share`) and its schedule offset (uniform in [30s, Cycle)).
- `FirstSeq` is `Now().UnixMilli()` when the courier starts.
- Each courier runs in its own goroutine after `Sleep(ctx, Ramp*(n-1)/N)`; Run waits for all of them. Courier `Log` is `io.Discard` (100 couriers printing progress would flood the terminal); `OnEvent` is `Stats.Observe`.
- A courier whose `RunCourier` returns an error is printed once (`courier 0002 stopped: …`) and not restarted.
- Totals line every `TotalsEvery` and once at the end: `couriers 100 · connected 98 · silent 2 · points 3200 · errors 0`.
- Instruments, meter `github.com/Yulian302/deliverit/simulator`:

| Name | Kind | Unit |
|---|---|---|
| `sim.points.sent` | Int64Counter | `{point}` |
| `sim.connects` | Int64Counter | `{connect}` |
| `sim.errors` | Int64Counter | `{error}` |
| `sim.couriers.connected` | Int64UpDownCounter | `{courier}` |
| `sim.couriers.silent` | Int64UpDownCounter | `{courier}` |

- `ids.go` explains in a comment why the format is copied from the Gateway (depguard) and which test pins it there.

- [ ] **Step 4: Run the package tests**

Run: `go test -race -count=3 ./simulator/...`
Expected: PASS

- [ ] **Step 5: Stop for review, then commit** (together with Task 5)

---

### Task 5: `cmd/sim`, `make sim`, docs, and the real-stack checks

**Files:**
- Create: `simulator/cmd/sim/main.go`
- Modify: `Makefile`, `README.md`, `docs/architecture/README.md`

**Interfaces:**
- Consumes: `fleet.Run`, `fleet.Config`, `fleet.Scenario`, `fleet.NewStats`, `fleet.Kyiv`, `platform/telemetry.Setup`.

- [ ] **Step 1: Write `main.go`**

Flags (defaults): `-gateway http://localhost:8080`, `-scenario steady`, `-couriers 100`, `-every 3s`, `-speed 25`, `-jitter 3`, `-ramp 0` (0 = one `-every`), `-duration 0` (0 = until Ctrl-C), `-seed 0` (0 = random), `-otlp localhost:4317` (empty = no metrics). Shape it like `fakecourier/main.go`: `run(args) error`, `signal.NotifyContext` for SIGINT/SIGTERM, the same HTTP client and sleep. `telemetry.Setup(ctx, Options{ServiceName: "simulator", Endpoint: *otlp})`, deferred shutdown with a 5s timeout, `otel.Meter(...)` → `fleet.NewStats`. Validate the config before anything starts. The package comment shows three example runs: default, `-couriers 500`, `-scenario courier-dropout`.

- [ ] **Step 2: Makefile**

Add `sim` to `.PHONY` and:

```make
## sim: simulated couriers against the running stack, e.g. `make sim` or `make sim args="-couriers 500 -scenario courier-dropout"`
sim:
	go run ./simulator/cmd/sim $(args)
```

- [ ] **Step 3: Docs**

- README "Development": a `make sim` line and one sentence on `args=`, `-scenario`, and where the metrics show up (Grafana → Explore → `sim_points_sent_total`).
- README layout row for `simulator/`: "the fake courier CLI and the courier simulator (`make sim`: up to 1,000 couriers, `steady` / `courier-dropout`)".
- README milestones: slice 4 status "In progress".
- `docs/architecture/README.md`: the Simulator modules row gets `fleet`; the intro's "planned" list drops "the simulator".

- [ ] **Step 4: Lint and all tests**

Run: `make lint && make test && make test-int`
Expected: 0 issues, all packages ok

- [ ] **Step 5: Real-stack checks** (`make up` first; record each result in the review notes)

1. `make sim args="-duration 30s"`. Expected: the totals line reaches `connected 100`, `errors 0`, and the exit is 0. `docker compose -f deploy/compose/docker-compose.yml exec redis redis-cli ZCARD <GEO key from positions/store.go>` ≥ 100.
2. Grafana (http://localhost:3000) → Explore → Prometheus: `sim_points_sent_total` and `sim_couriers_connected` have data within ~30s.
3. `make sim args="-duration 20s -otlp localhost:1"`. Expected: runs and exits 0 (Review Focus 3).
4. `make sim args="-couriers 500 -duration 2m"`, then Ctrl-C before the end. Expected: `connected 500`, `errors 0`, exit 0 within ~3s of Ctrl-C (Review Focus 2). Note the CPU use of the sim and the Gateway in the review notes.
5. `make sim` running, then `docker compose ... restart gateway`. Expected: `connected` drops and returns to 100 within ~15s; `errors` rises by about 100 (one 1012 each) and then stays flat (Review Focus 1).
6. `make sim args="-couriers 20 -scenario courier-dropout -duration 6m"` while watching `couriers.events` in Kafka UI. Expected: `courier.offline` and later `courier.online` for the silent couriers.

- [ ] **Step 6: Stop for review, then commit Tasks 4 and 5**

```bash
git add simulator/ Makefile README.md docs/architecture/README.md
git commit -m "feat(simulator): make sim runs up to 1,000 couriers with steady and courier-dropout scenarios"
```

## Out of scope

- Restaurants and customers in the simulator (slices 5–6), and the `peak`, `chaos-payment` and `double-tap` scenarios.
- End-to-end order latency metrics (no orders yet).
- A Grafana dashboard for the simulator (slice 7's dashboards pass).
- Running the simulator in CI (slice 8's load tests).
- Jittered reconnect backoff (only if Review Focus 1 shows a problem).
