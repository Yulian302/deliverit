# Slice 4, Task 3: `web/`, the Next.js App with `/login` and the `/ops` Map

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** open http://localhost:3001/login, pick "Ops desk", and see every simulated courier moving on a map of Kyiv. Each courier is coloured live, suspect or offline. Counters, the connection state and a Grafana link sit beside the map. The app is part of `make up`, and CI lints, type-checks, tests and builds it.

**Architecture:** one Next.js app (App Router, TypeScript) under `web/`. It talks only to the Gateway:
- **REST** goes through a Next.js rewrite. The browser calls `/v1/...` on the web app's own origin, and Next forwards the call to the Gateway, so the Gateway needs no CORS code.
- **The WebSocket** goes straight to `ws://localhost:8080/ws/ops`. The Gateway already allows browser origins listed in `WS_ORIGIN_PATTERNS`, and it moves to `localhost:3001`.

All the logic lives in plain TypeScript modules with no React and no DOM, so Vitest can test them:
- **`fleet`**: merges frames into one courier list and decides each courier's colour by age.
- **`feed`**: owns the socket, reconnects with backoff, and watches for a dead feed.
- **`session`**: keeps the login in localStorage.

The React pages only wire those modules to MapLibre and to the screen.

```
services/gateway/internal/api/demo_users.go   GET /v1/auth/demo-users (new, public)
api/openapi.yaml                              + /v1/auth/demo-users
web/ (new)
├── package.json, package-lock.json, tsconfig.json, next.config.ts, eslint.config.mjs, vitest.config.ts
├── Dockerfile, .dockerignore, .env.example
└── src/
    ├── app/
    │   ├── layout.tsx, globals.css, page.tsx (→ /login)
    │   ├── healthz/route.ts                  200 "ok" for the compose healthcheck
    │   ├── login/page.tsx                    demo users grouped by role → demo-login
    │   └── ops/page.tsx, OpsView.tsx, OpsMap.tsx, ops.module.css
    └── lib/
        ├── api/schema.d.ts                   generated from api/openapi.yaml (openapi-typescript)
        ├── api/client.ts                     listDemoUsers(), demoLogin()
        ├── session.ts                        saveSession, loadSession, clearSession
        └── ops/
            ├── frames.ts                     the /ws/ops frame types (api/websocket.md)
            ├── fleet.ts                      applySnapshot, applyUpdate, stateOf, counts, toGeoJSON, prune
            └── feed.ts                       OpsFeed: connect, reconnect, watchdog, close codes
```

**Tech Stack:** Next.js 16 (App Router, `output: "standalone"`), React 19, TypeScript, MapLibre GL JS 6, Vitest, openapi-typescript, ESLint (`eslint-config-next`), npm. Node 24 (the version in `.nvmrc`). Map tiles: OpenFreeMap's "liberty" style (`https://tiles.openfreemap.org/styles/liberty`). It is free and needs no key, so it meets SPEC §3.

**Spec:** `docs/SPEC.md`:
- §3 constraints: Next.js App Router + TypeScript; MapLibre GL with a free tile source that needs no key.
- §10: "TS types generated for the web app" from `api/openapi.yaml`.
- §11: one app under `web/` that talks only to the Gateway. `/ops` is a "live city map with every courier (coloured by state), jobs, counters, and links to Grafana". `/login` lets you "pick a demo user and role".
- §16: the tile source and visual design are left to the builder.

The `/ws/ops` contract is in `api/websocket.md`. Earlier work: `docs/superpowers/plans/2026-12-08-slice-4-task-2-ops-socket.md` (its decisions 5–8 are the rules this map follows).

## Before you start

This task needs task 2's `/ws/ops`. Branch `slice-4-task-3-web` from `slice-4-task-2-ops-socket` (pushed, but no PR yet). PR #12 is merged, so task 2's PR can target `main` and will show only its own 5 commits.

## Decisions made here

1. **`/login` lists users from a new public endpoint, `GET /v1/auth/demo-users`** (author's choice). It returns `{"users": [User…]}` from `DemoUsers()`: the 7 seeded users and none of the 1,000 sim couriers. It sends no token and needs none. A user added in Go shows up on the page without a second list to keep in step.
2. **REST goes through a Next.js rewrite** (author's choice). `/v1/:path*` is forwarded to `GATEWAY_URL`. Next reads `next.config.ts` when `next build` or `next dev` starts, so in Docker `GATEWAY_URL` is a build argument (`http://gateway:8080`). The default is `http://localhost:8080`. The WebSocket can't go through a rewrite, so the browser opens it at `NEXT_PUBLIC_WS_URL`, which defaults to `ws://localhost:8080` and is also fixed at build time.
3. **Tests: Vitest unit tests, plus lint, type-check and `next build` in CI, plus a smoke step** (author's choice). No Playwright. `make smoke` checks that `/login` and `/ops` return 200 and that `/v1/auth/demo-users` through the web app lists "Ops desk".
4. **The web app runs on port 3001.** Grafana already uses :3000, and the README links to it in several places. `WS_ORIGIN_PATTERNS` changes from `localhost:3000` (which was a guess made before Grafana took that port) to `localhost:3001` in compose and in `services/gateway/.env.example`.
5. **The login is kept in `localStorage`** (`deliverit.session`: token, expiresAt, user). The WebSocket needs the token in JavaScript (the bearer subprotocol), so an httpOnly cookie wouldn't help. An expired or unreadable session counts as no session. This is a demo with no passwords. A real deployment would use short-lived tokens and a strict CSP, which is noted in the README's security line.
6. **Courier state comes from age, plus events, both in Gateway time.** This is task 2's rule, written down here because the map now has to follow it:
   - age = latest frame's `now` − courier's `lastSeen`;
   - under 30s → `live`, under 90s → `suspect`, otherwise `offline`;
   - a `courier.offline` event whose `lastSeen` is at least the courier's own makes the courier `offline` straight away, until a newer position arrives;
   - a `courier.online` event for a courier the map doesn't have is ignored, because there is no position to draw yet.
7. **Couriers older than 10 minutes leave the map.** That is the snapshot's window, so the map shows the same couriers after a reconnect as it did before one.
8. **Reconnect rules** (`api/websocket.md`, close codes):
   - 1012, 1013, 1006 and any other unexpected close → reconnect with backoff: 1s, 2s, 4s… up to 30s, with ±20% jitter, reset once a snapshot arrives;
   - 4001 (token expired) → no reconnect; clear the session and go to `/login`;
   - no frame for 10s → close the socket and reconnect.
   - Every new socket starts over: its snapshot replaces the whole fleet.
9. **One `setData` per frame.** The fleet lives outside React state, in a ref. On each frame the map gets one GeoJSON `setData`, and React re-renders only the counters. At 1,000 couriers that is one redraw per second, not 1,000. A 1-second timer re-colours the map between frames so ages keep growing; frames already arrive at least every 5s.
10. **Plain CSS Modules, no UI library.** That means fewer dependencies, and SPEC §16 leaves the design to the builder.
11. **The OpenAPI types are generated into `web/src/lib/api/schema.d.ts`** with `npm run gen:api`, and the result is committed. The web CI job regenerates them and fails if anything changed, the same way `gen-check` works for Go. Go's `make gen` doesn't call npm, so Go-only work doesn't need Node.

## Global Constraints

- The web app talks only to the Gateway (SPEC §11). It never calls Location, Redis or Kafka.
- The token never appears in a URL, a log line or an error message on screen.
- Map tiles are keyless and free: no API key anywhere, no tracking script.
- The default map view is Kyiv: center `[30.53, 50.45]` (lng, lat), zoom 11. That matches the simulator's box `50.40,30.42`–`50.50,30.64`.
- Colours: live `#16a34a`, suspect `#f59e0b`, offline `#9ca3af`. Couriers are drawn as circles with radius 5.
- Thresholds are the server's: suspect at 30s, offline at 90s, gone at 600s, dead feed at 10s. They are defined once, in `fleet.ts` and `feed.ts`, as named constants.
- Go changes follow the existing rules: `make lint`, `make test`, and an OpenAPI entry for every public route.
- Node 24, pinned in `web/.nvmrc` and in CI's `setup-node`. Lock dependencies with `package-lock.json`, and use `npm ci` in CI and in Docker.
- Pin third-party GitHub Actions by commit SHA with a version comment, like the existing ones. Look up `actions/setup-node`'s SHA with `gh api repos/actions/setup-node/git/ref/tags/<tag>`.
- Commits: no Co-Authored-By trailer or any Claude attribution. Stop for author review before each commit.

## Review Focus

1. **The token expires while `/ops` is open.** The Gateway closes the socket with 4001. The page has to go to `/login` once, with no reconnect loop that keeps getting 401 on the handshake. *(Task 3: the `feed` test `4001 ends the feed and calls onExpired`. Task 4: the page clears the session.)* The browser shows a refused handshake as a 1006 close and can't tell it apart from a network error. So the page also checks `expiresAt` before each connect and before each reconnect.
2. **The Gateway is down when the page loads, or restarts while it's open.** The page has to show "reconnecting" and back off up to 30s without a crash or a blank page. When it's back, the new snapshot replaces the old fleet. *(Task 3: the backoff and reset tests.)*
3. **1,000 couriers.** One `setData` per frame. No React state per courier. A 1s re-colour timer that does no work while the tab is hidden. *(Task 4: done by hand with `make sim args="-couriers 1000"`. Check that the tab stays responsive.)*
4. **Tiles can't be reached** (no internet, OpenFreeMap down). MapLibre's `error` event shows a banner, "map tiles unavailable", and the counters and connection state still work. *(Task 4: in the hand checks, block the tile host in DevTools.)*
5. **React StrictMode mounts effects twice in dev.** That must not leave two sockets or two timers. `OpsFeed.close()` stops everything, and `close()` followed by a later close event doesn't reconnect. *(Task 3: the test `close() stops reconnects and timers`.)*

---

### Task 1: Gateway `GET /v1/auth/demo-users`, and the web origin on :3001

**Files:**
- Create: `services/gateway/internal/api/demo_users.go`
- Modify: `services/gateway/main.go` (route), `api/openapi.yaml`, `deploy/compose/docker-compose.yml` (`WS_ORIGIN_PATTERNS`), `services/gateway/.env.example` (and the git-ignored `.env` if present), `api/websocket.md` (the origin example, if it names 3000)
- Test: `services/gateway/internal/api/auth_test.go`, `services/gateway/routes_test.go`

**Interfaces:**
- Produces: `func NewDemoUsersHandler() http.Handler`. Response 200 `application/json`: `{"users":[{"id","name","role","restaurantId"?}]}`, in `DemoUsers()` order, reusing `userJSON`.
- Produces (OpenAPI): `GET /v1/auth/demo-users`, `operationId: listDemoUsers`, response schema `{users: User[]}` (required `users`), no `security`.

- [ ] **Step 1: Write the failing tests**

In `auth_test.go`, `TestDemoUsers_ListsSeededUsersOnly`:
- `GET` with no token → 200 with `Content-Type: application/json`;
- the decoded `users` list has 7 entries, in the same IDs and order as `auth.DemoUsers()`;
- the `0193a1b1-0000-7000-8000-0000000000d1` entry has `role == "ops"` and `name == "Ops desk"`;
- the `…a1` entry has `restaurantId == "0193a1b0-0000-7000-8000-000000000001"`;
- no ID starts with `0193a1b1-0000-7000-8001-`.

In `routes_test.go`, add the route to the span-name cases (`GET /v1/auth/demo-users`) and check that a request without a token gets 200 through the full `routes(...)` chain.

- [ ] **Step 2: Run them to verify they fail**

Run: `go test ./services/gateway/... -run 'DemoUsers|Routes'`
Expected: FAIL. `NewDemoUsersHandler` is undefined (a compile error).

- [ ] **Step 3: Implement**

- `demo_users.go`: `NewDemoUsersHandler` encodes `DemoUsers()` as `userJSON`.
- Register `app.Handle("GET /v1/auth/demo-users", telemetry.Route(api.NewDemoUsersHandler()))` next to demo-login.
- Add the OpenAPI path.
- Change `WS_ORIGIN_PATTERNS` to `localhost:3001` in compose and in `.env.example`. Update both comments: "the web app runs on localhost:3001; Grafana has :3000".

- [ ] **Step 4: Run the tests and lint**

Run: `go test ./services/gateway/... && make lint`
Expected: ok, 0 issues

- [ ] **Step 5: Commit** (after author review)

```bash
git add services/gateway api/openapi.yaml deploy/compose/docker-compose.yml api/websocket.md
git commit -m "feat(gateway): GET /v1/auth/demo-users lists the seeded demo users; web origin moves to :3001"
```

---

### Task 2: `web/` scaffold, API types, session and `/login`

**Files:**
- Create:
  - `web/` with `create-next-app` (`--ts --eslint --app --src-dir --use-npm --import-alias "@/*"`, no Tailwind), then remove the template's demo content and images;
  - `web/.nvmrc` (`24`), `web/.env.example`, `web/vitest.config.ts`;
  - `web/src/app/{layout.tsx,globals.css,page.tsx,healthz/route.ts,login/page.tsx,login/login.module.css}`;
  - `web/src/lib/api/{schema.d.ts,client.ts}`, `web/src/lib/session.ts`.
- Modify: root `.gitignore` (`web/node_modules`, `web/.next`, `web/next-env.d.ts`, `web/.env`), `Makefile`
- Test: `web/src/lib/session.test.ts`, `web/src/lib/api/client.test.ts`

**Interfaces:**
- Produces, in `session.ts`:
  - `type Session = { token: string; expiresAt: string; user: User }`;
  - `saveSession(s: Session): void`;
  - `loadSession(now?: Date): Session | null`. Returns `null` when there's nothing stored, when the stored value isn't valid JSON or lacks a field, or when `expiresAt <= now`.
  - `clearSession(): void`
  - The storage key is `"deliverit.session"`.
- Produces, in `client.ts`:
  - `type User = components["schemas"]["User"]`;
  - `listDemoUsers(): Promise<User[]>`;
  - `demoLogin(userId: string): Promise<Session>`;
  - `class ApiError extends Error { status: number; code?: string }`, built from the problem+json response body.
- Produces: `package.json` scripts:
  - `dev`: `next dev -p 3001`;
  - `build`;
  - `start`: `next start -p 3001`;
  - `lint`: `eslint .`;
  - `typecheck`: `tsc --noEmit`;
  - `test`: `vitest run`;
  - `gen:api`: `openapi-typescript ../api/openapi.yaml -o src/lib/api/schema.d.ts`.
- Produces: Makefile targets:
  - `web`: `npm --prefix web run dev`;
  - `web-check`: `npm --prefix web run lint && npm --prefix web run typecheck && npm --prefix web test`.

- [ ] **Step 1: Scaffold and pin**

Run `create-next-app` and remove the template's content. Add `vitest`, `openapi-typescript` and `maplibre-gl` (as a dependency). Set `output: "standalone"` in `next.config.ts`, plus `rewrites()` → `[{ source: "/v1/:path*", destination: \`${process.env.GATEWAY_URL ?? "http://localhost:8080"}/v1/:path*\` }]`. If the newest `typescript` major isn't supported by `next build` yet, pin the newest version that is, and record a ruling.
Run: `cd web && npm run build && npm run lint && npm run typecheck`
Expected: all succeed on the empty app

- [ ] **Step 2: Generate the API types**

Run: `cd web && npm run gen:api && grep -c listDemoUsers src/lib/api/schema.d.ts`
Expected: ≥ 1

- [ ] **Step 3: Write the failing tests**

`session.test.ts` (with a fake `localStorage` object assigned onto `globalThis` in `beforeEach`):
- save then load returns the same session;
- a session with `expiresAt` 1ms before `now` → `null`;
- `"not json"` stored → `null`, and no exception is thrown;
- an object without `token` → `null`;
- `clearSession` then `loadSession` → `null`.

`client.test.ts` (with `fetch` stubbed via `vi.stubGlobal`):
- `listDemoUsers` calls `GET /v1/auth/demo-users` and returns `users`;
- `demoLogin("id")` POSTs `{"userId":"id"}` with `Content-Type: application/json` and returns `{token, expiresAt, user}`;
- a 404 problem+json `{code:"not_found"}` rejects with `ApiError` where `status === 404` and `code === "not_found"`;
- a non-JSON 502 rejects with `ApiError` where `status === 502`;
- the token never appears in any `ApiError` message.

- [ ] **Step 4: Run the tests to verify they fail**

Run: `cd web && npm test`
Expected: FAIL, because the modules don't export these yet

- [ ] **Step 5: Implement `session.ts`, `client.ts`, the pages and `healthz`**

- `/`: `redirect("/login")`.
- `/healthz`: `GET` returns `new Response("ok")`.
- `/login` (a client component):
  - loads the users, shows them grouped by role (Ops, Customers, Restaurants, Couriers), one button per user with the name and role;
  - on click, calls `demoLogin`, then `saveSession`;
  - `ops` → `router.push(next ?? "/ops")`, where `next` is a `?next=` that starts with `/` and not `//`;
  - other roles → "Signed in as {name}. The {role} view arrives in a later slice." plus a sign-out button;
  - an error shows "Couldn't reach the Gateway (HTTP {status})" and a retry button.
- `layout.tsx`: the title "DeliverIt", and a header with the app name.

- [ ] **Step 6: Run the checks**

Run: `make web-check && cd web && npm run build`
Expected: lint 0 problems, typecheck ok, all Vitest tests pass, build ok

- [ ] **Step 7: Check by hand** (`make up` for the Gateway, then `make web`)

Open http://localhost:3001/login. Expected: 7 users in 4 groups. Clicking "Ops desk" goes to `/ops` (a 404 until task 4 is fine). DevTools → Application → Local Storage has `deliverit.session`. Clicking "Olena" shows the later-slice message.

- [ ] **Step 8: Commit** (after author review)

```bash
git add .gitignore Makefile web
git commit -m "feat(web): Next.js app with /login over the Gateway's demo users"
```

---

### Task 3: `fleet` and `feed`: the map's logic, without the map

**Files:**
- Create: `web/src/lib/ops/{frames.ts,fleet.ts,feed.ts}`
- Test: `web/src/lib/ops/fleet.test.ts`, `web/src/lib/ops/feed.test.ts`

**Interfaces:**
- Produces, in `frames.ts` (fields exactly as in `api/websocket.md`):
  - `CourierPosition {courierId, lat, lng, seq, ts, lastSeen}`;
  - `CourierEvent {type: "courier.online" | "courier.offline", courierId, lastSeen}`;
  - `SnapshotFrame {type:"snapshot", now, complete, truncated, couriers}`;
  - `UpdateFrame {type:"update", now, couriers, events}`;
  - `Frame = SnapshotFrame | UpdateFrame`;
  - `parseFrame(data: string): Frame | null`. Returns `null` for anything that isn't JSON or has an unknown `type`.
- Produces, in `fleet.ts`:
  - `SUSPECT_AFTER_MS = 30_000`, `OFFLINE_AFTER_MS = 90_000`, `FORGET_AFTER_MS = 600_000`;
  - `type CourierState = "live" | "suspect" | "offline"`;
  - `type Courier = { id, lat, lng, lastSeen: number /*ms*/, offlineEvent: boolean }`;
  - `class Fleet` with:
    - `now: number`;
    - `applySnapshot(f)`: replaces everything;
    - `applyUpdate(f)`;
    - `stateOf(c): CourierState`;
    - `prune()`: drops couriers with age ≥ `FORGET_AFTER_MS`;
    - `counts(): {live, suspect, offline}`;
    - `toGeoJSON(): FeatureCollection<Point, {id, state}>`;
    - `size: number`.
  - `now` advances only from frames, or through `tick(sinceFrameMs)`. That call sets `now` = the last frame's `now` + `sinceFrameMs`, where `sinceFrameMs` is measured with the browser's monotonic clock (`performance.now()`) since that frame arrived, so colours keep moving between frames without ever reading the browser's wall clock.
- Produces, in `feed.ts`:
  - `FEED_DEAD_AFTER_MS = 10_000`, `BACKOFF_MIN_MS = 1_000`, `BACKOFF_MAX_MS = 30_000`;
  - `type FeedStatus = "connecting" | "live" | "reconnecting" | "expired" | "closed"`;
  - `class OpsFeed`, built with `{ url, token: () => string | null, onFrame(f: Frame), onStatus(s: FeedStatus), onExpired(), WebSocketImpl?, random?: () => number }`, and methods `start()` and `close()`.
  - Timers use the global `setTimeout`/`clearTimeout`, so tests drive them with `vi.useFakeTimers()`.

- [ ] **Step 1: Write the failing `fleet` tests**

Use fixed ISO times.
- `snapshot replaces the fleet`: two snapshots in a row leave only the second one's couriers.
- `update keeps the newest lastSeen`: an update with an older `lastSeen` for a known courier changes nothing; a newer one moves it.
- `state by age`: age 29_999 → live, 30_000 → suspect, 89_999 → suspect, 90_000 → offline.
- `offline event`:
  - with `lastSeen` ≥ the courier's → offline even at age 10s;
  - a later position with a newer `lastSeen` → live again;
  - an offline event with an older `lastSeen` is ignored.
- `online event for an unknown courier is ignored` (size unchanged).
- `prune forgets couriers older than 10 minutes`, and `toGeoJSON` no longer has them.
- `counts and toGeoJSON agree`: 3 couriers in 3 states → `{live:1, suspect:1, offline:1}`, and the features carry `state`, with coordinates `[lng, lat]`.
- `tick advances now between frames`: after a frame, `tick(31_000)` turns a fresh courier suspect.
- `parseFrame`: returns `null` for `"{"`, for `{"type":"nope"}` and for `"null"`.

- [ ] **Step 2: Write the failing `feed` tests**

Use a `FakeSocket` class that records `protocols`, plus helpers `open()`, `message(obj)` and `closeWith(code)`. Use fake timers and `random: () => 0.5` (no jitter).
- `opens with the bearer subprotocol`: `protocols` deep-equals `["bearer", "<token>"]`, and status goes `connecting`, then `live` after the snapshot.
- `reconnects with backoff after 1006`: the second socket appears after 1_000ms, the third after a further 2_000ms; status is `reconnecting`.
- `backoff resets after a snapshot`.
- `backoff caps at 30s`.
- `1012 and 1013 reconnect`.
- `4001 ends the feed and calls onExpired`: no new socket after 60s of fake time; status `expired`.
- `no frame for 10s closes and reconnects`: after 10_000ms with no message, `close()` was called on the socket, and a new one follows.
- `a missing token is treated as expired`: `token: () => null` → `onExpired`, and no socket is created.
- `close() stops reconnects and timers`: `close()`, then the old socket's close event, then 60s → no new socket; `vi.getTimerCount() === 0`.
- `bad frames are ignored`: an invalid message doesn't call `onFrame` and doesn't close the socket.

- [ ] **Step 3: Run them to verify they fail**

Run: `cd web && npm test -- src/lib/ops`
Expected: FAIL, because the modules aren't defined

- [ ] **Step 4: Implement `frames.ts`, `fleet.ts` and `feed.ts`**

Jitter: `delay * (0.8 + 0.4 * random())`. `close()` sets a `closed` flag that every callback checks first.

- [ ] **Step 5: Run the checks**

Run: `make web-check`
Expected: all pass

- [ ] **Step 6: Commit** (after author review)

```bash
git add web/src/lib/ops
git commit -m "feat(web): fleet merges ops frames and colours couriers by age; feed reconnects with backoff"
```

---

### Task 4: the `/ops` page: map, counters and sign-in guard

**Files:**
- Create: `web/src/app/ops/{page.tsx,OpsView.tsx,OpsMap.tsx,ops.module.css}`
- Modify: `web/.env.example` (`GATEWAY_URL`, `NEXT_PUBLIC_WS_URL`, `NEXT_PUBLIC_GRAFANA_URL=http://localhost:3000`)

**Interfaces:**
- Consumes: `Fleet`, `OpsFeed`, `parseFrame` (task 3); `loadSession`, `clearSession` (task 2).
- Produces: `OpsMap` props `{ data: FeatureCollection, onError(message: string) }`. It's a client component, imported with `next/dynamic` and `ssr: false`, because MapLibre needs `window`.

- [ ] **Step 1: Implement the guard and the view**

- `page.tsx` renders `OpsView`, a client component.
- On mount, `OpsView` loads the session. If there's none, or the role isn't `ops`, it calls `router.replace("/login?next=/ops")`.
- Then it starts one `OpsFeed` with:
  - `url` = `${NEXT_PUBLIC_WS_URL ?? "ws://localhost:8080"}/ws/ops`;
  - `token` = `() => loadSession()?.token ?? null` (that also checks `expiresAt`, Review Focus 1);
  - `onExpired` → `clearSession()` + `router.replace("/login?next=/ops")`.
- The `Fleet` lives in a `useRef`. On each frame it applies the frame, prunes, and calls `setData` once.
- A 1s interval calls `tick` and `setData`. It skips the work when `document.hidden`.
- The effect's cleanup calls `feed.close()` and clears the interval (Review Focus 5).

- [ ] **Step 2: Implement the map**

`OpsMap`:
- `new maplibregl.Map({ style: "https://tiles.openfreemap.org/styles/liberty", center: [30.53, 50.45], zoom: 11 })`;
- a GeoJSON source `couriers`;
- a circle layer with `circle-color` `["match", ["get","state"], "live", "#16a34a", "suspect", "#f59e0b", "#9ca3af"]`, radius 5, and a white 1px stroke;
- `map.on("error")` → `onError("Map tiles unavailable")`;
- on unmount, `map.remove()`;
- import `maplibre-gl/dist/maplibre-gl.css`.

- [ ] **Step 3: Implement the side panel**

The panel shows:
- the counts (live / suspect / offline, each with its colour);
- the feed status ("Live", "Connecting…", "Reconnecting…");
- "Snapshot incomplete: Location didn't answer; filling from live updates", when `complete === false`;
- "More than 5,000 couriers; some are missing", when `truncated`;
- the time since the last frame;
- links to Grafana (`${NEXT_PUBLIC_GRAFANA_URL}/explore`);
- a sign-out button (`clearSession` → `/login`).

The layout is the map filling the page with the panel on the right. Below 768px the panel goes under the map.

- [ ] **Step 4: Run the checks**

Run: `make web-check && cd web && npm run build`
Expected: all pass, and the build lists `/ops` and `/login`

- [ ] **Step 5: Check by hand** (`make up`, `make web`, `make sim`). Record each result in the review notes.

1. Log in as Ops desk. Expected: about 100 green dots in Kyiv within 5s, moving every few seconds; counters show `live ≈ 100`.
2. `make sim args="-scenario courier-dropout"`. Expected: some dots turn amber after 30s and grey after 90s, then green again when the courier comes back.
3. Stop the sim. Expected: all dots turn amber, then grey. After 10 minutes, they're gone.
4. `docker compose -f deploy/compose/docker-compose.yml restart gateway`. Expected: "Reconnecting…", then "Live" again, and the dots are back.
5. Go to `/ops` in a fresh private window. Expected: you land on `/login?next=/ops`. Log in as Olena, then open `/ops`. Expected: you're sent back to login.
6. Set the token to expire: in DevTools, edit `deliverit.session.expiresAt` to a past time and reload. Expected: you land on `/login`, and there's no reconnect loop in the Network tab.
7. Block `tiles.openfreemap.org` in DevTools (Network request blocking) and reload. Expected: the "Map tiles unavailable" banner appears, and the counters still update.
8. `make sim args="-couriers 1000"`. Expected: the tab stays responsive. In DevTools → Performance, frames are at most about 1 long task per second.

- [ ] **Step 6: Commit** (after author review)

```bash
git add web
git commit -m "feat(web): /ops map shows every courier live, suspect or offline, with counters"
```

---

### Task 5: Packaging: Docker, `make up`, CI and smoke

**Files:**
- Create: `web/Dockerfile`, `web/.dockerignore`
- Modify: `deploy/compose/docker-compose.yml` (service `web`), `.github/workflows/ci.yml` (job `web`), `scripts/smoke.sh`, `Makefile` (help text), `README.md`, `docs/architecture/README.md`

**Interfaces:**
- Produces: the compose service `web`:
  - image `deliverit/web:dev`, built from `../../web` with build args `GATEWAY_URL=http://gateway:8080`, `NEXT_PUBLIC_WS_URL=ws://localhost:8080`, `NEXT_PUBLIC_GRAFANA_URL=http://localhost:3000`;
  - `ports: ["3001:3001"]`;
  - healthcheck `wget -qO- http://127.0.0.1:3001/healthz`;
  - `depends_on: gateway: service_started`.

- [ ] **Step 1: Dockerfile**

Three stages on `node:24-alpine`:
- `deps`: `npm ci`;
- `build`: `next build`, with the build args as `ENV`;
- `run`: copies `.next/standalone`, `.next/static` and `public`, runs as `USER node` with `PORT=3001 HOSTNAME=0.0.0.0`, and starts with `node server.js`.

`.dockerignore`: `node_modules`, `.next`, `.env`, `.env.*` but not `.env.example`.
Run: `docker build -t deliverit/web:dev web && docker run --rm -d -p 3001:3001 --name web-check deliverit/web:dev && sleep 3 && wget -qO- localhost:3001/healthz; docker rm -f web-check`
Expected: `ok`

- [ ] **Step 2: Compose and smoke**

Add the `web` service. In `smoke.sh`, add a final step, "Web app":
- `/login` → 200;
- `/ops` → 200;
- `http://localhost:3001/v1/auth/demo-users` contains `"Ops desk"`, which proves the rewrite reaches the Gateway.

Run: `make up && make smoke`
Expected: all steps pass, including the new one

- [ ] **Step 3: CI**

Add a job `web`: `needs: gate`, the same `if`, `ubuntu-24.04`, `timeout-minutes: 10`. Steps:
- checkout;
- setup-node (pinned SHA) with `node-version-file: web/.nvmrc`, `cache: npm`, `cache-dependency-path: web/package-lock.json`;
- `npm ci`, with `working-directory: web` for this step and the rest;
- `npm run gen:api` + `git diff --exit-code src/lib/api/schema.d.ts`;
- `npm run lint`, `npm run typecheck`, `npm test`, `npm run build`.

Running `make up` in the e2e job builds the web image too.
Run: `cd web && npm ci && npm run gen:api && git diff --exit-code src/lib/api/schema.d.ts && npm run lint && npm run typecheck && npm test && npm run build`
Expected: every command exits 0

- [ ] **Step 4: Docs**

- README:
  - Quick start: "open http://localhost:3001/login → Ops desk, with `make sim` running";
  - Prerequisites: Node 24 (only to work on `web/`);
  - `make web` and `make web-check` under "Run a service outside Docker";
  - the repository layout row for `web/`;
  - the status line;
  - the security note from decision 5.
- `docs/architecture/README.md`: the web app box and modules row.

The full slice 4 demo write-up is task 4 (the next plan).

- [ ] **Step 5: Lint and all tests**

Run: `make lint && make test && make web-check && make test-int`
Expected: 0 issues; all Go packages ok; all Vitest tests pass

- [ ] **Step 6: Commit** (after author review)

```bash
git add web/Dockerfile web/.dockerignore deploy/compose/docker-compose.yml .github/workflows/ci.yml scripts/smoke.sh Makefile README.md docs/architecture/README.md
git commit -m "build(web): web app in make up, CI job for lint/typecheck/tests/build, smoke checks the pages"
```
