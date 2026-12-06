# Slice 3, Task 3 — Position Fan-out and `LocationService` RPCs

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every stored position is published to Redis Pub/Sub for the Gateways (`pos.courier.<id>`, at most 1/s per courier, and a sampled `pos.ops`), and Location answers two Connect-RPC queries: `NearbyCouriers` (for Dispatch) and `GetPosition`.

**Architecture:** The publishing happens in task 1's save script. After a successful save, the script publishes the encoded `CourierPosition` if the courier's last publish was at least 1s ago, and to `pos.ops` if at least 5s ago. The last-publish times live in the courier's hash. A stale point publishes nothing. The script compares against Location's clock, not the record time, so replaying a backlog can't flood the channels. `NearbyCouriers` is a second Lua script: `GEOSEARCH` ordered by distance, keep couriers seen within the last 90s (`couriers:last_seen`), stop at `limit`. Both RPCs are served by `positions.Handler`, mounted on Location's existing HTTP server (:8083) beside the probes, in the same way as Payment's `Route`.

**Spec:** §6 (Redis Pub/Sub channels `pos.courier.<courierId>` ≤1/s and `pos.ops` sampled; lossy fan-out, nothing stored), §7.3 step 3 (`NearbyCouriers(restaurant, radius)`, Dispatch steps the radius 1 → 2 → 4 km and filters by courier state itself), §7.5 step 3 (publish after a stored point), §10 (`LocationService (NearbyCouriers, GetPosition)`).

**Decisions:** memory `slice-3-decisions` (RPCs are built in this task, not with Dispatch).

## Rules

- **Proto** `proto/deliverit/location/v1/location.proto` (same package as `gps.proto`, with the same compatibility comment):
  - `message CourierPosition { string courier_id = 1; double lat = 2; double lng = 3; int64 seq = 4; google.protobuf.Timestamp ts = 5; google.protobuf.Timestamp last_seen = 6; }`. It's the Pub/Sub payload (protobuf binary) and the RPC result.
  - `service LocationService { rpc NearbyCouriers(NearbyCouriersRequest) returns (NearbyCouriersResponse); rpc GetPosition(GetPositionRequest) returns (GetPositionResponse); }`
  - `NearbyCouriersRequest { double lat = 1; double lng = 2; double radius_m = 3; int32 limit = 4; }` and `NearbyCouriersResponse { repeated NearbyCourier couriers = 1; }`, with `NearbyCourier { CourierPosition position = 1; double distance_m = 2; }`, nearest first.
  - `GetPositionRequest { string courier_id = 1; }` and `GetPositionResponse { CourierPosition position = 1; }`.
  - The comments state the errors: INVALID_ARGUMENT for a bad UUID, coordinates out of range (same limits as `Validate`), `radius_m` outside (0, 50000], or `limit` outside 0..100 (0 means 20). `GetPosition` gives NOT_FOUND for a courier never seen. `GetPosition` returns the position however old it is: `last_seen` tells the caller.
- **Fan-out** (constants in `store.go`): `PublishEvery = time.Second` on channel `pos.courier.<id>` (`CourierChannel(id uuid.UUID) string`), and `OpsPublishEvery = 5 * time.Second` on `OpsChannel = "pos.ops"`. The hash gets two fields, `pub_at` and `ops_pub_at` (Unix ms). `Get` ignores them. The script receives Location's `now` in ms and the encoded payload as ARGV. The channel names are ARGV too, since channels aren't keys.
- **Store interface changes:** `Save(ctx, p Position, seenAt, now time.Time) (applied bool, err error)`, where `Service.Ingest` passes `s.now()` as `now`. `Nearby(ctx context.Context, q NearbyQuery, seenSince time.Time) ([]NearbyCourier, error)`.
- **Model** (`model.go`): `NearbyQuery{Lat, Lng, RadiusM float64; Limit int}` with `Validate() error` wrapping `ErrInvalid` and applying the default limit. `NearbyCourier{Position Position; LastSeen time.Time; DistanceM float64}`. `LiveWindow = 90 * time.Second` is the SPEC's "lost" threshold, which the task 4 sweeper will reuse.
- **Service:** `Nearby(ctx, q NearbyQuery) ([]NearbyCourier, error)` passes `seenSince = now − LiveWindow`. `Position(ctx, id uuid.UUID) (Position, time.Time, bool, error)` delegates to `Store.Get`.
- **Nearby script:** `GEOSEARCH couriers:geo FROMLONLAT lng lat BYRADIUS r m ASC WITHDIST`, with no COUNT (stale entries could otherwise fill it). Keep members whose `ZSCORE couriers:last_seen` ≥ seenSince, stop at limit, then `HMGET` each kept courier's hash for the exact lat/lng/seq/ts/last_seen. GEO's coordinates are rounded, so the hash is the source.
- **RPC handler** `services/location/internal/positions/rpc.go`: `Route(svc *Service, log *slog.Logger) (string, http.Handler, error)`, a copy of Payment's pattern (otelconnect with `WithTrustRemote`, `rpcx.AccessLog`). `ErrInvalid` → INVALID_ARGUMENT, not found → NOT_FOUND, anything else → UNAVAILABLE, logged.
- **main.go:** mount the route on a mux inside the existing `httpx.Chain`. `/readyz` doesn't change. Remove the "task 3" comment. In the compose header, 8083 becomes "location (Connect, for debugging)".
- **No new metrics.** Publishing is part of an applied save. A Pub/Sub message with no subscribers isn't a failure.

## Steps

- [ ] 1. `location.proto`, `make gen`, `buf lint`.
- [ ] 2. Model + service: `NearbyQuery.Validate` table test (default limit 20, bounds, NaN), `Service.Nearby` passes `now − 90s` (fake store), `Ingest` passes `now` to `Save`. Update the fake store in `service_test.go`.
- [ ] 3. Store: extend `saveScript`, add `nearbyScript`. Redis integration tests (`store_integration_test.go`):
  - subscribe to `pos.courier.<id>` and `pos.ops`. Three applied points at `now`, `now+400ms` and `now+1s` → courier channel gets the 1st and 3rd, ops gets only the 1st. The decoded `CourierPosition` equals the saved point, with `last_seen` = seenAt;
  - a stale point at `now+10s` → nothing published;
  - nearby: 3 couriers at 100 m, 600 m and 3 km, plus one seen 2 min ago at 50 m → radius 1000 gives the 100 m and 600 m couriers, in that order, with exact coordinates. `limit 1` gives the 100 m one only;
  - `Get` still works on a hash that has `pub_at`.
- [ ] 4. `rpc.go` + `rpc_test.go` (httptest + connect client + fake store): GetPosition found / NOT_FOUND / bad UUID → INVALID_ARGUMENT; NearbyCouriers maps fields and keeps the order; radius 0 → INVALID_ARGUMENT; store error → UNAVAILABLE.
- [ ] 5. `main.go` wiring. In `main_test.go`, start Location in-process and call `GetPosition` over Connect for an unknown courier → NOT_FOUND (this proves the route is mounted). In `ingest_integration_test.go`, a point produced to Kafka reaches a `pos.courier.<id>` subscriber.
- [ ] 6. Compose comment, README (Location row: RPCs and channels), architecture doc if it lists Location's interfaces. `make lint test test-int`, `make up`. Manual check: `redis-cli SUBSCRIBE pos.ops`, send points over `/ws/courier`, see them arrive; `buf curl` or `curl` the Connect JSON endpoint `NearbyCouriers` on :8083. Stop for review.

## Review focus

- **Backlog flood:** after a Location outage, replaying an hour of points must publish at most 1/s per courier. That's why the throttle uses Location's `now`, not `seenAt`. Test: 10 points with seenAt 3s apart but the same `now` → one message.
- **Stale couriers in Nearby:** a courier last seen 10 min ago is still in `couriers:geo` (it's removed only by task 4, if ever). They must not be offered jobs (covered in step 3).
- **COUNT before filter:** with a COUNT, stale nearby couriers would crowd out live ones. Test: 3 stale couriers closer than 1 live one, `limit 1` → the live one.
- **Rounded coordinates:** results come from the hash, not GEO (covered by "exact coordinates" in step 3).
- **Lua number limits:** `pub_at` and `now` in ms are about 1.8e12, exact in a double. Keep comparisons with `tonumber`.

## Out of scope

The Gateway's Pub/Sub subscriber and `/ws/track/{orderId}` (they need Dispatch's job → courier mapping) and `/ws/ops` (ops view). Liveness, `location_db` and `couriers.events` (task 4). The fake courier CLI and demos (task 5). Removing long-lost couriers from `couriers:geo` (task 4 decides).
