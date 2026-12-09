# DeliverIt architecture

How the system works today (slice 2, plus slice 3's Location service: courier GPS, live positions and liveness, and slice 4's ops feed and ops map), drawn at different levels. The design and its reasons are in [SPEC.md](../SPEC.md); these pages show what is **built**. Parts the spec plans but that don't exist yet (Dispatch, the Gateway's tracking socket, the web app's customer, restaurant and courier views) are left out or marked *planned*.

| Page | What it shows |
|---|---|
| this page | the system as a whole: containers, how they talk, the layers inside each service, and what runs inside Order and Location |
| [flows.md](flows.md) | runtime behaviour as sequence diagrams: placing an order, the outbox relay, the payment worker, the sweep, the circuit breaker, cancelling, the consumer's internals, courier GPS, courier liveness |
| [data.md](data.md) | data: the databases (ER diagrams), Redis keys, the state machines, Kafka topics and events |
| [code.md](code.md) | code structure as UML class diagrams: the platform packages, the payment step and the liveness sweeper |

The diagrams are [Mermaid](https://mermaid.js.org/); GitHub renders them in place.

---

## 1. System context

Who uses the system and what it depends on.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    customer(["Customer<br/>(curl, later the web app)"])
    courier(["Courier<br/>(phone: for now the fake courier CLI or the simulator)"])
    ops(["Developer / ops"])
    system["DeliverIt<br/>food delivery backend"]
    grafana["Grafana<br/>traces · logs · metrics"]

    customer -- "REST + JWT<br/>:8080" --> system
    courier -- "WebSocket + JWT<br/>GPS every few seconds" --> system
    ops -- "Kafka UI :8090<br/>Connect :8081 / :8082 / :8083" --> system
    system -- "OTLP" --> grafana
    ops -- ":3000" --> grafana
```

There is no real payment provider: the **Payment** service plays one (a mock PSP), and can be told to misbehave for the resilience demos.

## 2. Containers

Everything `make up` starts ([docker-compose.yml](../../deploy/compose/docker-compose.yml)). Arrows point from caller to callee, or from producer to consumer.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    client(["Client"])
    courierc(["Courier app"])
    opsc(["Ops desk<br/>(browser)"])
    web["<b>Web app</b> :3001<br/>Next.js: /login, /ops map<br/>proxies /v1/* to the Gateway"]
    gw["<b>Gateway</b> :8080<br/>public REST API, /ws/courier, /ws/ops<br/>JWT check, demo login"]
    order["<b>Order</b> :8081<br/>catalog, orders, idempotency, cancel<br/>outbox relay, payment worker, sweep"]
    pay["<b>Payment</b> :8082<br/>mock payment provider<br/>(chaos settings)"]
    loc["<b>Location</b> :8083<br/>GPS ingest, live positions<br/>NearbyCouriers, GetPosition, ListCouriers<br/>liveness sweeper, outbox relay"]
    kafka[["<b>Kafka</b> 4.4, KRaft, 1 broker<br/>orders.events, orders.events.dlq<br/>courier.gps, couriers.events"]]
    redis[("<b>Redis</b><br/>latest positions (GEO)<br/>Pub/Sub pos.courier.*, pos.ops")]
    odb[("<b>order_db</b><br/>Postgres, role order_svc")]
    pdb[("<b>payment_db</b><br/>Postgres, role payment_svc")]
    ldb[("<b>location_db</b><br/>Postgres, role location_svc<br/>liveness, outbox")]

    client -- "REST + JWT<br/>problem+json errors" --> gw
    gw -- "Connect-RPC (h2c)<br/>OrderService" --> order
    order -- "Connect-RPC (h2c)<br/>PaymentService<br/>retries + breaker" --> pay
    order -- "relay produces<br/>key = order ID" --> kafka
    kafka -- "payment worker consumes<br/>group order-payment" --> order
    order --> odb
    pay --> pdb
    courierc -- "WebSocket, bearer subprotocol<br/>GPS points (JSON)" --> gw
    gw -- "produces courier.gps<br/>key = courier ID, acks=1" --> kafka
    kafka -- "consumes courier.gps<br/>group location" --> loc
    loc -- "Lua: store if newer seq,<br/>publish ≤ 1/s" --> redis
    loc --> ldb
    loc -- "relay produces couriers.events<br/>key = courier ID" --> kafka
    opsc -- "pages, /v1/* (login)" --> web
    web -- "/v1/* rewrite" --> gw
    opsc -- "WebSocket /ws/ops<br/>snapshot, then 1 update/s" --> gw
    gw -- "ListCouriers (snapshot)" --> loc
    redis -- "Pub/Sub pos.ops" --> gw
    kafka -- "reads couriers.events<br/>no group, from the end" --> gw
```

Also running: **otel-lgtm** (Tempo, Loki, Prometheus and Grafana on :3000), which every Go service sends its traces, logs and metrics to over OTLP; and **Kafka UI** on :8090. All three databases live in one Postgres server, but each service has its own role and database and can't connect to the others'. The Gateway reads `couriers.events` and subscribes to `pos.ops` for the ops map (`/ws/ops`, [websocket.md](../../api/websocket.md)): every instance sees every message, so it reads Kafka without a consumer group, from the end. `pos.courier.*` has no subscriber yet: the customer's tracking socket is *planned*, and so is Dispatch, which will consume `couriers.events`.

### Startup order

One-shot jobs prepare the database and Kafka before the services start. `depends_on` conditions in compose enforce the order.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    pg[("Postgres<br/>healthy")] --> om["order-migrate<br/>(goose)"]
    pg --> pm["payment-migrate<br/>(goose)"]
    pg --> lm["location-migrate<br/>(goose)"]
    k[["Kafka<br/>healthy"]] --> oki["order-kafka-init<br/>creates topics"]
    k --> lki["location-kafka-init<br/>creates topics"]
    r[("Redis<br/>healthy")] --> loc["location"]
    pm -- "completed" --> pay["payment<br/>healthy"]
    om -- "completed" --> order["order"]
    oki -- "completed" --> order
    pay -- "healthy" --> order
    lm -- "completed" --> loc
    lki -- "completed" --> loc
    order -- "started" --> gw["gateway"]
    lki -- "completed" --> gw
    gw -- "started" --> web["web"]
```

The Gateway waits only for Order, Location and Redis to have *started*: it answers 503 while Order is down, and the ops map just goes without data while Location or Redis is, so none of them should hold it back. It needs `courier.gps` and `couriers.events` to exist, hence `location-kafka-init`. The jobs run the service's own image with another command (`order migrate`, `order kafka-init`, `payment migrate`, `location migrate`, `location kafka-init`), then exit. Kafka auto-creates no topics: they only ever come from `kafka-init`. The web app waits only for the Gateway to have started: its pages load without it and say so.

Rules that hold everywhere (SPEC §6):

- **Sync calls (Connect-RPC)** only where the caller needs the answer now: Gateway → Order, Order → Payment, and (planned) Dispatch → Location's `NearbyCouriers`.
- **Every state change other services care about is an event**, written to the **outbox** in the same transaction as the change and published by the relay. Never published straight from a request handler. Order's `orders.events` and Location's `couriers.events` both work this way.
- **Lossy streams are the exception.** A GPS point (`courier.gps`, Redis Pub/Sub) is replaced by the next one a few seconds later, so it's produced directly, with no outbox, and a lost one is acceptable.
- **Each service owns its data.** Postgres enforces it: `payment_svc` cannot even connect to `order_db`.

## 3. Layers inside a service

Every service has the same shape (SPEC §13). Arrows are "calls / depends on". Lint rules ([.golangci.yml](../../.golangci.yml)) enforce the boundaries.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart TB
    subgraph svc["services/&lt;name&gt;/"]
        main["main.go<br/>config, wiring, modes: serve | migrate | kafka-init | healthcheck"]
        subgraph internal["internal/&lt;module&gt;/ (one package per module)"]
            rpc["rpc.go — transport<br/>protobuf ⇄ domain types, errors → Connect codes"]
            service["service.go — business rules<br/>validation, decisions<br/>(no HTTP, no RPC, no SQL, no protobuf)"]
            model["model.go — domain types and errors<br/>+ the Store interface"]
            store["store.go — storage<br/>transactions through sqlc, or Redis Lua"]
            dbgen["dbgen/ — generated by sqlc<br/>from db/queries/*.sql"]
        end
    end
    subgraph platform["platform/ — shared, generic, never imports a service"]
        p1["httpx · rpcx · identity · health · run"]
        p2["config · logging · telemetry"]
        p3["pg · redis · kafka · outbox (+ pgoutbox) · consumer · inbox"]
    end
    gen["gen/ — generated from proto/ by buf<br/>(the only thing services share)"]

    main --> rpc
    main --> store
    main --> platform
    rpc --> service
    service --> model
    store -. "implements Store" .-> model
    store --> dbgen
    rpc --> gen
    store --> p3
```

What each layer may import (enforced by `depguard`):

| Code | May not import | Why |
|---|---|---|
| `service.go`, `model.go` | `net/http`, `connectrpc.com`, `gen/`, `jackc/pgx`, `database/sql` | business rules stay testable with in-memory fakes |
| `platform/**` | anything under `services/` | shared code stays generic |
| one service | another service's packages | services talk only through `gen/` contracts and Kafka |
| `simulator/**` | anything under `services/` | it tests the public API, so it may only use it |

The modules today:

| Service | Modules (`internal/`) |
|---|---|
| Gateway | `api` (HTTP handlers, problem+json, the courier and ops WebSockets), `auth` (EdDSA JWT, demo users, 1,000 generated sim couriers), `gps` (the `courier.gps` producer), `ops` (the ops hub: `pos.ops` and `couriers.events` in, one update frame a second out) |
| Order | `catalog` (restaurants, menus), `ordering` (orders, idempotency, transitions, cancel), `payment` (Payment client, worker, sweep: authorize and void) |
| Payment | `payments` (authorize, capture, void, chaos) |
| Location | `positions` (GPS ingest, the Redis store and fan-out, the `LocationService` RPC, including `ListCouriers` for the ops snapshot), `liveness` (the sweeper, `courier_liveness`, couriers.events) |
| Web app (`web/`, not Go) | `lib/api` (typed calls, types generated from `api/openapi.yaml`), `lib/session` (the login in `localStorage`), `lib/ops` (`fleet`: merges `/ws/ops` frames, colours couriers by age; `feed`: the socket, reconnects with backoff, a 10s dead-feed watch), `app/login`, `app/ops` (the MapLibre map, OpenFreeMap tiles). Only the Gateway is called. |
| Simulator (not a service) | `courier` (one fake courier: demo login, `/ws/courier`, a straight-line route that can bounce inside a box, reconnects, silences, events), `fleet` (runs up to 1,000 couriers with staggered starts and the `steady` / `courier-dropout` scenarios, and turns their events into OTel metrics). It uses only the public API; lint forbids imports from `services/`. |

The outbox's Postgres half (`pgoutbox`) and its advisory lock (`pg.WithLock`) are in `platform/`: Order and Location use the same code, each with its own `outbox` table and lock key.

## 4. Inside the Order process

`order serve` runs four things for its whole lifetime. They start in this order and stop in reverse (SPEC §9.3).

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    subgraph proc["order serve (one process)"]
        http["HTTP server<br/>OrderService RPC<br/>/livez /readyz"]
        relay["Outbox relay<br/>1 goroutine, only while it<br/>holds the advisory lock"]
        cons["Payment consumer<br/>1 goroutine per assigned partition"]
        sweep["Payment sweep<br/>1 goroutine, a round every 30s:<br/>pending payments, then pending voids"]
        pool[("pgx pool")]
        kcl["Kafka client"]
        pcl["Payment client<br/>retries + breaker"]
    end

    http --> pool
    relay --> pool
    relay --> kcl
    cons --> kcl
    cons --> pool
    cons --> pcl
    sweep --> pool
    sweep --> pcl
```

**Shutdown on SIGTERM:** `/readyz` fails → the HTTP server drains in-flight requests (up to 20s) → the consumer and the sweep stop (each finishes the record or order in hand, the consumer commits its offsets and leaves the group) → the relay stops → the Kafka client and the pool close → telemetry is flushed.

Several Order instances can run side by side:

- **Relay:** only the instance holding a Postgres advisory lock publishes; the others wait to take over.
- **Consumer:** Kafka spreads the partitions across the instances.
- **Sweep:** each order is handled under `FOR UPDATE SKIP LOCKED`, so two sweeps never work on the same order.

## 5. Inside the Location process

`location serve` runs four things for its whole lifetime, plus the HTTP server.

```mermaid
%%{init: {"theme": "default", "themeVariables": {"lineColor": "#8b949e", "transitionColor": "#8b949e"}}}%%
flowchart LR
    subgraph proc["location serve (one process)"]
        http["HTTP server<br/>LocationService RPC<br/>/livez /readyz (Redis only)"]
        ing["GPS ingester<br/>1 goroutine per assigned<br/>courier.gps partition"]
        sweeper["Liveness sweeper<br/>a tick every 2s, only while it<br/>holds its advisory lock"]
        relay["Outbox relay<br/>only while it holds<br/>its advisory lock"]
        rdb[("Redis client")]
        pool[("pgx pool")]
        kcl["Kafka clients<br/>(consumer, producer)"]
    end

    http --> rdb
    ing --> kcl
    ing --> rdb
    sweeper --> rdb
    sweeper --> pool
    relay --> pool
    relay --> kcl
```

- **The GPS path never touches Postgres.** At one point every 3s per courier, a write per point would be the bottleneck. The ingester runs one Lua script per point in Redis, which stores it if its `seq` is newer, publishes it (throttled) and, if the courier isn't marked as reported live, adds it to `couriers:woke`.
- **Postgres is only for liveness and its outbox**, so `/readyz` checks Redis alone: a Postgres outage pauses liveness reports (the sweeper and the relay retry), but GPS ingest and the RPCs keep working.
- **Several instances:** Kafka spreads the `courier.gps` partitions; the sweeper and the relay each run on one instance at a time (two separate advisory locks), and the others wait to take over.

**Shutdown on SIGTERM:** `/readyz` fails → the HTTP server drains → the ingester stops (committing its offsets) → the sweeper and the relay stop → the Kafka client, the pool and Redis close → telemetry is flushed.
