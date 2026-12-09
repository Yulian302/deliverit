# DeliverIt

[![ci](https://github.com/Yulian302/deliverit/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Yulian302/deliverit/actions/workflows/ci.yml)

DeliverIt is a food-delivery platform written in Go. Customers order from restaurants, restaurants prepare the food, and the system sends a nearby courier, with live tracking on a map. It's a learning and portfolio project about production-grade distributed systems: idempotency, a transactional outbox, event-driven services, geo-matching and observability. Understanding every part matters more than adding features.

**Status:** slices 1 to 3 of 8 are done, and slice 4 is in progress. Customers can place an order (idempotently), and it gets paid asynchronously: the Order service publishes events through a transactional outbox to Kafka, and its payment worker calls a mock payment provider behind retries and a circuit breaker. A sweep reconciles payments whose outcome is unknown, and a cancelled order always has its payment voided. Couriers stream GPS over a WebSocket: the Location service keeps their live positions in Redis, answers "who is near this point?", fans positions out for live tracking, and announces when a courier goes online or offline. `make sim` drives up to 1,000 simulated couriers around Kyiv through the same public API, and the Gateway's `/ws/ops` socket streams them to the Next.js ops map at http://localhost:3001, where each courier is coloured live, suspect or offline. One request can be followed as a single trace from the Gateway, through Kafka, to the Payment service. CI runs lint, tests, generated-code drift checks, a vulnerability scan and an end-to-end smoke test.

![One request traced from gateway to order to Postgres](docs/img/slice1-trace.png)

## Prerequisites

- Docker with Compose v2 (`docker compose`)
- Go, at the version in [go.mod](go.mod) (to develop; not needed to run the stack)
- `curl` and `jq` (used by `make smoke`)
- Go, for `make smoke` and `make sim` too: they run the simulator's couriers with `go run`
- Node 24 (see [web/.nvmrc](web/.nvmrc)), only to work on the web app outside Docker

## Quick start

```bash
make up      # build images and start the whole stack; returns once everything is healthy
make smoke   # end-to-end check against the running stack
make down    # stop the stack (Postgres data is kept)
make clean   # stop the stack and delete its data (fresh database next `make up`)
```

> **Upgrading an existing stack:** each service's database and role are created by [postgres-init.sql](deploy/compose/postgres-init.sql), which Postgres runs only when its volume is new. When a service is added (Payment, for example), run `make clean` once before `make up`.

`make smoke` checks that a search returns the 10 seeded restaurants nearest first and that bad input gets a `400 application/problem+json` response. It places an order with 10 racing duplicate requests (one order, one event), waits for it to be paid, cancels it and checks that its payment was voided. A fake courier then streams GPS over the WebSocket, and the test checks that Location stored it, fanned it out, dropped a stale point and announced the courier online. It checks that the web app serves `/login` and `/ops` and that its `/v1` proxy reaches the Gateway. It also checks that the requests show up in Tempo as whole traces (gateway → order → Kafka → payment) with their logs in Loki. It finishes by printing a trace ID so you can open it in Grafana.

See the ops map: run `make sim` in another terminal, open http://localhost:3001/login and pick **Ops desk**. Every simulated courier moves on a map of Kyiv, green while its GPS is fresh, amber after 30s of silence, grey after 90s.

Try the API yourself:

```bash
curl -s 'http://localhost:8080/v1/restaurants?near=50.4501,30.5234' | jq
```

Log in as a demo user (no password; the users are listed in [users.go](services/gateway/internal/auth/users.go)) and use the token:

```bash
token=$(curl -s -H 'Content-Type: application/json' \
  -d '{"userId":"0193a1b1-0000-7000-8000-0000000000c1"}' \
  http://localhost:8080/v1/auth/demo-login | jq -r .token)
curl -s -H "Authorization: Bearer $token" http://localhost:8080/v1/auth/me | jq
```

`make logs` follows every service (`make logs svc=order` for one), and `make ps` shows container health.

## Local URLs

| What | URL |
|---|---|
| Web app (`/login`, `/ops` map) | http://localhost:3001 |
| Gateway (public API) | http://localhost:8080 |
| Order (Connect, for debugging) | http://localhost:8081 |
| Payment (Connect, for debugging) | http://localhost:8082 |
| Location (Connect: `NearbyCouriers`, `GetPosition`; emits `courier.online` / `courier.offline`) | http://localhost:8083 |
| Grafana (traces, logs, metrics) | http://localhost:3000 |
| Kafka UI | http://localhost:8090 |
| OTLP gRPC / HTTP (for services run locally) | localhost:4317 / localhost:4318 |
| Postgres | localhost:5433 |
| Redis | localhost:6379 |
| Kafka | localhost:9094 |

Each service has `/livez` and `/readyz` health endpoints.

## Development

```bash
make test       # unit tests with the race detector, in random order
make test-int   # unit + integration tests (needs Docker: starts real Postgres etc.)
make lint       # golangci-lint (pinned version, no global install needed)
make gen        # regenerate protobuf (buf) and SQL (sqlc) code; commit the result
make gen-check  # fail if regenerating changes any file (CI runs this)
```

Simulate couriers against the running stack (after `make up`):

```bash
make sim                                              # 100 couriers driving around Kyiv, until Ctrl-C
make sim args="-couriers 500 -duration 5m"            # the spec's load: ~170 GPS points/s
make sim args="-scenario courier-dropout"             # 20% lose signal for 2 min every 4 min: offline, then online again
```

Each simulated courier logs in through `POST /v1/auth/demo-login` as one of 1,000 generated demo couriers (`0193a1b1-0000-7000-8001-000000000001` to `…000000001000`), then streams GPS over `/ws/courier`, exactly like a phone. The simulator prints its totals every 10s (connected, silent, points sent, errors) and sends them to Grafana: open Explore, choose Prometheus and query `sim_points_sent_total`, `sim_couriers_connected` or `sim_errors_total`. `go run ./simulator/cmd/sim -h` lists every flag.

To see the raw frames the ops map draws from, open http://localhost:8080/livez in a browser, then run this in its developer console (it logs in as the ops desk and prints every frame of `/ws/ops`; the format is in [api/websocket.md](api/websocket.md)):

```js
const { token } = await (await fetch("/v1/auth/demo-login", { method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ userId: "0193a1b1-0000-7000-8000-0000000000d1" }) })).json();
const ws = new WebSocket("ws://localhost:8080/ws/ops", ["bearer", token]);
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

The first frame is a snapshot of every courier seen in the last 10 minutes; then an `update` arrives every second with the positions that changed and any `courier.online` / `courier.offline` events.

Run a service outside Docker:

```bash
make db-up        # throwaway Postgres on localhost:5432 (removed on db-down)
make migrate      # apply Order's migrations
make run-order    # Order with services/order/.env
make run-gateway  # Gateway with services/gateway/.env
make db-down      # stop and remove the local Postgres
```

Work on the web app with its dev server (hot reload), against the Gateway from `make up`. `make web` first stops the `web` container (both need port 3001, the only browser origin the Gateway's WebSocket allows); `make up` brings it back:

```bash
npm --prefix web ci   # once, and after package-lock.json changes
make web              # http://localhost:3001 (stops the web container first)
make web-check        # lint, type-check and unit tests (Vitest)
npm --prefix web run gen:api   # after changing api/openapi.yaml: regenerate the TypeScript types
```

The web app keeps the login token in `localStorage`, because the WebSocket needs it in JavaScript (the `bearer` subprotocol). That's fine for a demo without passwords; a real deployment would use short-lived tokens and a strict Content Security Policy.

The first run creates each service's `.env` from its committed `.env.example`. `make migration name=<snake_case_name>` adds a new Order migration.

## Repository layout

| Path | Contents |
|---|---|
| [services/](services/) | Deployable services: `gateway` (public HTTP API), `order` (catalog, orders, outbox relay, payment worker) and `payment` (mock payment provider) and `location` (courier positions: GPS ingest, live fan-out over Redis Pub/Sub, `NearbyCouriers` / `GetPosition` RPCs, courier liveness published to `couriers.events`) |
| [platform/](platform/) | Shared building blocks: config, logging, telemetry, health, HTTP server, RPC, Postgres (with a single-holder advisory lock), Redis, Kafka, outbox relay and its Postgres store, consumer with inbox |
| [proto/](proto/) | Protobuf contracts between services |
| [gen/](gen/) | Code generated from `proto/` (committed; checked by `make gen-check`) |
| [api/](api/) | OpenAPI description of the public HTTP API (the web app's TypeScript types are generated from it) and the WebSocket protocol |
| [deploy/](deploy/) | Docker Compose stack for local runs |
| [web/](web/) | Next.js app (App Router, TypeScript): `/login` (pick a demo user) and `/ops` (MapLibre map of every courier, live over `/ws/ops`); talks only to the Gateway |
| [simulator/](simulator/) | Clients that use only the public API (demo login + `/ws/courier`): the fake courier CLI (`cmd/fakecourier`, one courier) and the courier simulator (`cmd/sim`, `make sim`: up to 1,000 couriers, scenarios `steady` and `courier-dropout`) |
| [scripts/](scripts/) | End-to-end smoke test |
| [tools/](tools/) | Pinned dev tools (buf, protoc plugins, goose) in their own Go module |
| [docs/](docs/) | Design spec, [architecture diagrams](docs/architecture/README.md) and implementation plans |

## Milestones

The MVP is built in thin vertical slices. Each one runs end to end before the next one starts.

| # | Slice | Status |
|---|---|---|
| 1 | Walking skeleton | ✅ Done |
| 2 | Place order + payment: idempotency keys, outbox → Kafka, async payment, circuit breaker | ✅ Done |
| 3 | Courier location: GPS ingest, Redis GEO, live fan-out, liveness | ✅ Done |
| 4 | Simulator + ops map | 🚧 In progress: courier simulator, the ops socket and the ops map done |
| 5 | Dispatch: offers with expiry, atomic accept, leader lease | Planned |
| 6 | Web app: customer, restaurant and courier views | Planned |
| 7 | Resilience + observability pass: timeouts, rate limiting, DLQ, dashboards, SLOs | Planned |
| 8 | Load + chaos tests, recorded numbers, ADRs | Planned |

### Slice 1: walking skeleton

One real request runs through every layer, can be followed as a single trace, and is checked automatically on every push.

`GET /v1/restaurants?near=lat,lng` goes Gateway → Order (Connect RPC) → Postgres and returns the seeded restaurants, nearest first. In Grafana it is one trace with 7 spans (see the screenshot above), and both services' log lines for it carry the same `trace_id`.

- **Shared platform ([platform/](platform/)):** environment config validated at startup, structured JSON logging with trace IDs, OpenTelemetry traces/metrics/logs over OTLP, `/livez` and `/readyz` probes, an HTTP server with request-ID and tracing middleware, graceful shutdown, a Postgres pool with migrations and readiness checks, and shared Connect RPC plumbing.
- **Order service:** owns the restaurant catalog. Migrations (table, location index, seed data), sqlc-generated queries, the `ListRestaurants` RPC, and a `migrate` subcommand.
- **Gateway:** the public HTTP API, described in [api/openapi.yaml](api/openapi.yaml). Couriers stream GPS over the WebSocket `/ws/courier`, described in [api/websocket.md](api/websocket.md). Errors are `application/problem+json`, so bad input is a 400, never a 500.
- **Contract:** the RPC is defined in protobuf ([proto/](proto/)), and Go code is generated from it with buf into [gen/](gen/).
- **Local stack:** Docker Compose with Postgres, Redis, Kafka, Kafka UI and Grafana (Tempo, Loki, Prometheus), plus both services and a one-off migration job. Every image is pinned to an exact version. `make smoke` checks the search, the 400 case, the full trace in Tempo and the logs in Loki.
- **CI:** golangci-lint, buf lint and buf breaking (catches incompatible proto changes), unit tests, integration tests against a real Postgres, a check that generated code is up to date, govulncheck, and the end-to-end smoke test. It runs once per push: branches without a PR get their own run, and a branch with an open PR is covered by the PR's run.

### Slice 2: place order + payment

A customer places an order and it gets paid without the request waiting for the payment, and nothing is lost or done twice along the way, whatever fails.

- **Auth:** demo login issues an EdDSA-signed JWT; the Gateway checks it and passes the caller to Order, which checks ownership.
- **Idempotent ordering:** `POST /v1/orders` requires an `Idempotency-Key`. Racing duplicates wait on one database row and all get the same order back. Reusing a key for a different request is a 422.
- **Transactional outbox:** every state change writes its event in the same transaction. A relay (one active instance, by advisory lock) publishes it to Kafka, keyed by order ID.
- **Consumer platform:** one goroutine per partition, retries with backoff, then a dead-letter topic. An inbox table skips duplicate events, and per-order version checks catch gaps.
- **Payment service:** a mock payment provider, idempotent per order ID, with settings that make it slow, failing, declining or timing out after it has already charged.
- **Payment step:** Order's worker authorizes each new order, with retries and a circuit breaker. An unknown outcome is never treated as failure: a sweep asks Payment what happened and finishes the job.
- **Cancel:** `POST /v1/orders/{id}/cancel` before the restaurant accepts. The payment is always voided afterwards, even if Payment was down at the time.

#### Demos

Start the stack (`make up`), log in as a customer, and define a helper:

```bash
token=$(curl -s -H 'Content-Type: application/json' \
  -d '{"userId":"0193a1b1-0000-7000-8000-0000000000c1"}' \
  http://localhost:8080/v1/auth/demo-login | jq -r .token)
order() { # $1 = Idempotency-Key; prints the order
  curl -s -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -H "Idempotency-Key: $1" \
    -d '{"restaurantId":"0193a1b0-0000-7000-8000-000000000001",
         "items":[{"menuItemId":"0193a1b2-0000-7000-8000-000000000101","quantity":2}],
         "delivery":{"lat":50.4501,"lng":30.5234,"address":"Khreshchatyk 22"}}' \
    http://localhost:8080/v1/orders
}
status() { curl -s -H "Authorization: Bearer $token" http://localhost:8080/v1/orders/$1 | jq -r .status; }
```

**1. Place an order and follow it.** The response is `202 PENDING_PAYMENT`; a moment later the order is paid.

```bash
id=$(order "demo-$RANDOM" | jq -r .id); status $id   # PENDING_PAYMENT
sleep 2; status $id                                   # AWAITING_RESTAURANT
```

In Grafana (http://localhost:3000 → Explore → Tempo), search for the trace of `POST /v1/orders`: it runs from the Gateway through Order and Postgres, into Kafka, and on through the payment worker to the Payment service. The events are in Kafka UI (http://localhost:8090), topic `orders.events`.

**2. Retries never make a second order.** Send the same request 10 times at once with one key:

```bash
key="dup-$RANDOM"; for i in $(seq 10); do order $key & done | jq -r .id | sort | uniq -c   # 10 × one ID
```

**3. Payment failing.** Make every authorization fail, then place a few orders:

```bash
PSP_FAIL_RATE=1 docker compose -f deploy/compose/docker-compose.yml up -d payment   # or: docker compose … stop payment
for i in 1 2 3; do order "down-$RANDOM" | jq -r .id; done
make logs svc=order   # "payment outcome unknown", then the breaker opens: calls fail at once
```

The orders stay `PENDING_PAYMENT`: an unknown outcome isn't a failure, and the Gateway keeps accepting orders. Restore Payment (`docker compose -f deploy/compose/docker-compose.yml up -d payment`, without the variable). Within about a minute the sweep finds them, asks Payment, authorizes them, and they move to `AWAITING_RESTAURANT`. To see the harder case, use `PSP_TIMEOUT_RATE=1`: Payment authorizes and then never answers. The sweep finds the authorization with `GetPayment` and never charges twice. Orders still unpaid after 5 minutes are voided, then `FAILED`.

**4. Cancel, and the payment is voided.**

```bash
cancel() { curl -s -X POST -H "Authorization: Bearer $token" -H "Idempotency-Key: c-$1" http://localhost:8080/v1/orders/$1/cancel; }
id=$(order "demo-$RANDOM" | jq -r .id); sleep 2
cancel $id | jq -r .status    # CANCELLED (again: same answer, Idempotent-Replayed: true)
sleep 2                       # the void follows asynchronously: outbox → Kafka → worker → Payment
curl -s -H 'Content-Type: application/json' -d "{\"orderId\":\"$id\"}" \
  http://localhost:8082/deliverit.payment.v1.PaymentService/GetPayment | jq -r .payment.status   # PAYMENT_STATUS_VOIDED
```

Now cancel with Payment stopped (`docker compose … stop payment`): the cancel still answers `CANCELLED` at once. Start Payment again, and within a minute the sweep voids the payment (`void sweep voided payment of cancelled order` in the logs). Cancelling a delivered or failed order is a `409 order_not_cancellable`.

### Slice 3: courier location

Couriers stream their position, and the system always knows where each one is, who is near a point, and who has gone silent, without ever writing a GPS point to Postgres.

- **Courier WebSocket:** `GET /ws/courier` on the Gateway. The token travels in the subprotocol list (`bearer, <jwt>`), so it never appears in a URL or access log. Each point goes to Kafka `courier.gps`, keyed by the token's courier ([api/websocket.md](api/websocket.md)).
- **GPS ingest:** Location consumes `courier.gps` and stores each point in Redis (a per-courier hash and a GEO set) in one Lua script that drops late or repeated points (`seq` not above the stored one).
- **Live fan-out:** the same script publishes the point on Redis Pub/Sub `pos.courier.<id>` (at most once a second per courier) and `pos.ops` (every 5s), for live tracking and the ops map.
- **Queries:** `LocationService.NearbyCouriers` (nearest first, only couriers seen in the last 90s) and `GetPosition`, over Connect on :8083. Dispatch will use them in slice 5.
- **Liveness:** a sweeper (one active instance, by advisory lock) marks a courier suspect after 30s without GPS and lost after 90s. `courier.online` and `courier.offline` go to `couriers.events` through Location's own transactional outbox.
- **Fake courier:** [simulator/cmd/fakecourier](simulator/cmd/fakecourier/main.go) logs in as a demo courier and streams GPS like a phone, reconnecting when the Gateway restarts.

#### Demos

Start the stack (`make up`) and a courier (Andrii, `…b1`), moving north-east from Khreshchatyk at 25 km/h, one point every 3s, until Ctrl-C:

```bash
go run ./simulator/cmd/fakecourier          # -h for the flags
```

**1. Its position, and who is nearby.** In another terminal:

```bash
loc() { curl -s -H 'Content-Type: application/json' -d "$2" http://localhost:8083/deliverit.location.v1.LocationService/$1; }
loc GetPosition '{"courierId":"0193a1b1-0000-7000-8000-0000000000b1"}' | jq .position
loc NearbyCouriers '{"lat":50.4501,"lng":30.5234,"radiusM":2000}' | jq '.couriers[] | {id: .position.courierId, distanceM}'
```

In Kafka UI (http://localhost:8090), topic `couriers.events` has a `courier.online` record keyed by the courier's ID, a couple of seconds after its first point.

**2. Live fan-out is throttled.** Watch the courier's channel while it sends a point every 300ms; at most one message a second comes through:

```bash
go run ./simulator/cmd/fakecourier -every 300ms                       # terminal 1
docker compose -f deploy/compose/docker-compose.yml exec redis \
  redis-cli SUBSCRIBE pos.courier.0193a1b1-0000-7000-8000-0000000000b1  # terminal 2
```

**3. Stale points are dropped.** Send one point with an old sequence number. `GetPosition` doesn't change:

```bash
go run ./simulator/cmd/fakecourier -seq 1 -points 1
```

(Each run starts `seq` at the current time in milliseconds, so a new run always continues above the last one, the way a phone keeps its counter.)

**4. A courier goes silent.** Stop the courier with Ctrl-C. About 30s later it is suspect (no event: nobody needs to know yet); after 90s it is lost, and `couriers.events` gets `courier.offline`. Start it again: `courier.online`. The records' envelopes carry versions 1, 2, 3, so a consumer can tell their order.

**5. The Gateway restarts.** With a courier running, `docker compose -f deploy/compose/docker-compose.yml restart gateway`. The CLI prints `the Gateway closed the socket: 1012`, reconnects, and keeps counting `seq`; no point is out of order.

How it all fits together, as diagrams: [docs/architecture/](docs/architecture/README.md).

## Design

[docs/SPEC.md](docs/SPEC.md) is the full MVP design: services, events, state machines, failure handling, and the acceptance criteria each slice works toward.

[docs/architecture/](docs/architecture/README.md) shows what is built so far, as diagrams: the containers and the layers inside each service, sequence diagrams of placing and paying for an order, the databases and state machines, and UML class diagrams of the platform packages.
