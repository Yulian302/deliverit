# Slice 3, Task 2 — Gateway `/ws/courier`

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A signed-in courier opens a WebSocket to the Gateway at `/ws/courier` and streams GPS points; the Gateway produces each one to Kafka `courier.gps` (key = courier ID, value = `GpsPoint`), where task 1's Location consumer already stores it.

**Architecture:** `GET /ws/courier` → token from `Sec-WebSocket-Protocol: bearer, <token>`, verified before the upgrade (401/403 as problem+json) → upgrade with `github.com/coder/websocket` → read loop: JSON text frame → shape check → `GpsPoint` with `courier_id` from the **token** → `gps.Producer.TryProduce` (non-blocking, async). The route is mounted beside the app routes, outside the 5s `Deadline`. Open sockets are tracked so shutdown closes them with 1012 and then flushes the producer.

**Spec:** §6 (`courier.gps`, key = courier ID, Gateway produces), §7.5 steps 1–2 (`{lat, lng, seq, ts}` every 3s; `acks=1`, small linger, a lost point is acceptable), §8 (per-connection send buffer, slow clients disconnected), shutdown order ("close WebSockets with a 'reconnect' close code"), §9 auth (JWT, roles, ownership).

**Decisions:** memory `slice-3-decisions` (WS bearer subprotocol; malformed GPS dropped, no DLQ).

## Rules

- **Library:** `github.com/coder/websocket` v1.8.15. It takes a `context.Context` on every read and write and finds `http.Hijacker` through `Unwrap`, so it works through `statusWriter` and otelhttp.
- **Auth (before the upgrade):** the client offers subprotocols `bearer, <jwt>`. Missing or malformed → 401. Invalid or expired → 401 with the same generic detail as `Authenticate`. A role other than `courier` → 403. The server selects `bearer`, never echoing the token. The `Authorization` header isn't used on this route, because browsers can't set it on a WebSocket.
- **Identity:** `courier_id` = the token's subject, parsed as a UUID (not a UUID → 401). Nothing in a message can change it.
- **Token expiry:** when the token's `exp` passes, the server closes with **4001 "token expired"**, so the client logs in again and reconnects. This needs `(*auth.Issuer).VerifyUntil(token) (identity.Identity, time.Time, error)`, which returns `exp`. `Verify` calls it and stays as it is.
- **Origin:** default is same-origin only (the library's check). `WS_ORIGIN_PATTERNS` (comma-separated, e.g. `localhost:3000`) allows the web app. Clients that send no `Origin` (the CLI) pass.
- **Client → server message** (text frame, JSON): `{"lat": 52.52, "lng": 13.405, "seq": 17, "ts": "2026-12-06T10:00:00Z"}`. Unknown fields are ignored. The Gateway checks only the **shape**: valid JSON, `lat`, `lng` and `seq` present (pointer fields), `seq ≥ 1`, `ts` RFC 3339. Ranges, the 2^53 limit and clock skew stay in Location (`positions.Validate`), the one owner of those rules. Bad shape → dropped and counted; the socket stays open (a lossy stream).
- **Limits:** read limit 1 KiB (the library closes with 1009). Binary frame → close 1003. A point within **200 ms** of the last accepted one on the same socket → dropped (`rate`), which protects Kafka from a runaway client. A second socket of the same courier is allowed: `seq` deduplicates.
- **Server → client:** nothing in this task (offers come with Dispatch). **Ping** every 20s; no pong within 10s → close. That's how dead phones are noticed.
- **Producer** (`services/gateway/internal/gps`): `kafka.NewClient` plus `kgo.RequiredAcks(kgo.LeaderAck())`, `kgo.DisableIdempotentWrite()` (franz-go requires it with acks=1), `kgo.ProducerLinger(5*time.Millisecond)`, `kgo.MaxBufferedRecords(10_000)`. Use `TryProduce`: a full buffer drops the point (`buffer`) instead of blocking the read loop. Async delivery errors are counted (`failed`) and logged at warn, at most once per 10s. The Gateway doesn't create the topic (`location kafka-init` does) and `/readyz` doesn't check Kafka, consistent with not checking Order.
- **Shutdown:** `srv.RegisterOnShutdown(sockets.CloseAll)` closes every socket with **1012 "service restart"**. After `run.ServeHTTP` returns: `sockets.Wait` (bounded by the grace period), then `producer.Flush`, then close. This is the spec order: sockets, then flush, then clients.
- **Counts:** OTel counter `gateway.gps.points{result=produced|invalid|rate|buffer|failed}` and up-down counter `gateway.ws.connections`. Plus in-process counts for tests. No span per point (one every 3s per courier is noise). The handshake has its normal HTTP span.
- **Logs:** connect and disconnect at info, with `courier_id`, close code and duration.

## Steps

- [ ] 1. `go get github.com/coder/websocket@v1.8.15`. `auth.VerifyUntil` + test (`exp` returned equals issue time + TTL; Verify unchanged).
- [ ] 2. `services/gateway/internal/gps/producer.go`: `type Producer struct`, `NewProducer(brokers []string) (*Producer, error)`, `TryProduce(p *locationv1.GpsPoint) error` (key = `p.CourierId`; returns `kgo.ErrMaxBuffered` when full), `Flush(ctx) error`, `Close()`, `Counts() Counts`. Integration test with `kafkatest`: 3 points → consumed from `courier.gps` with key = courier ID and an equal `GpsPoint`.
- [ ] 3. `services/gateway/internal/api/courier_ws.go`: `NewCourierSocketHandler(iss *auth.Issuer, pub PointPublisher, sockets *Sockets, log *slog.Logger, opts CourierSocketOptions) http.Handler`, where `type PointPublisher interface{ TryProduce(*locationv1.GpsPoint) error }`. `Sockets`: `CloseAll()` and `Wait(ctx) error`. Tests (httptest + fake publisher + fake clock where needed):
  - no subprotocol → 401; garbage token → 401; customer token → 403; non-UUID subject → 401;
  - valid courier → upgrade, selected subprotocol `bearer`; 2 points → published with `courier_id` = the token's subject, even when the JSON carries `"courier_id"` of someone else;
  - bad JSON / missing `seq` / bad `ts` → not published, `invalid` counted, socket still open (the next good point is published);
  - two points 50 ms apart → second counted `rate`; publisher returns `kgo.ErrMaxBuffered` → counted `buffer`, socket open;
  - binary frame → close 1003; 2 KiB frame → close 1009; token with 1s TTL → close 4001; `CloseAll` → close 1012 and `Wait` returns.
- [ ] 4. `main.go`: settings `KAFKA_BROKERS` (required), `WS_ORIGIN_PATTERNS`. A root mux: `GET /ws/courier` → `telemetry.Route` + `RequestID`, `AccessLog`, `Recover` (no `Authenticate`, no `Deadline`); everything else → the current chain. Shutdown wiring as in Rules. `main_test.go`: Gateway in-process with kafkatest → courier logs in (`/v1/auth/demo-login`), dials `/ws/courier`, sends 3 points → all 3 on `courier.gps`, through the real middleware chain (this proves hijack works through `statusWriter` and otelhttp).
- [ ] 5. Compose: gateway gets `KAFKA_BROKERS`, `WS_ORIGIN_PATTERNS: localhost:3000` and `depends_on: location-kafka-init: service_completed_successfully`. `.env.example`. `api/websocket.md`: the route, auth, message format, close codes (1003, 1009, 1012, 4001), ping. A link to it from the README.
- [ ] 6. `make lint test test-int`, `make up`. Manual check: `websocat --protocol "bearer, $TOKEN" ws://localhost:8080/ws/courier`, send a point, see it in Redis (`HGETALL courier:<id>`). Stop for review.

## Review focus

- **Token in logs:** the `Sec-WebSocket-Protocol` header carries the JWT. Nothing may log request headers (AccessLog, Recover, error paths). Test: a failed handshake's log output doesn't contain the token.
- **The 5s Deadline:** if `/ws/courier` ends up inside `Deadline`, every socket dies after 5s. Test: in `main_test.go`, the socket is still open and publishing after 6s (use a short ping interval so it isn't idle).
- **Courier spoofing:** a `courier_id` in the JSON must be ignored (covered in step 3).
- **Slow Kafka:** with Kafka down, reads must keep going and points get dropped (`buffer`) once the buffer fills, never blocking pings or other sockets (covered by the `ErrMaxBuffered` test).
- **Shutdown with open sockets:** `make up`, connect, `docker compose stop gateway`. The client sees 1012 and the Gateway exits within the grace period (manual, step 6).

## Out of scope

Pub/Sub fan-out, `/ws/track/{orderId}` and the `LocationService` RPCs (task 3). Liveness and `couriers.events` (task 4). The fake courier CLI and demo (task 5). `POST /v1/courier/online|offline` and offers over the socket (Dispatch slice). Redis-backed rate limits across Gateway instances.
