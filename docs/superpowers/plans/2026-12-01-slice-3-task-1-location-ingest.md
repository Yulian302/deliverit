# Slice 3, Task 1 — Location Service and GPS Ingest

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A new Location service consumes raw courier GPS points from the Kafka topic `courier.gps` and keeps each courier's latest position in Redis: a GEO index for "who is near X" and a hash with `seq`, `ts` and `last_seen`. Out-of-order and duplicate points are dropped by `seq` (last-write-wins on `seq`, not arrival time), atomically, even with several Location instances.

**Architecture:** `courier.gps` (key = courier ID, value = protobuf `GpsPoint`, no Envelope: a sensor stream has no aggregate version or event ID) → Location's consumer (group `location`, one goroutine per partition per poll, offsets marked after processing) → `positions.Service.Ingest` (validation) → `RedisStore.Save`, one Lua script: compare `seq`, then `GEOADD` + `HSET` + `ZADD couriers:last_seen`. No inbox and no Postgres: `seq` is the deduplication. Malformed points are dropped and counted (no DLQ).

**Spec:** §6 (Location owns latest positions; `courier.gps`, group `location`, 1h retention, 6 partitions), §7.5 steps 2–3, §8 table "GPS stream: `seq` per courier; last-write-wins on `seq`".

**Decisions:** recorded in memory `slice-3-decisions` (2026-12-01).

## Rules

- **Topic** `courier.gps`: 6 partitions, retention 1h, created by `location kafka-init`. Key = courier ID (so one courier's points stay ordered).
- **`GpsPoint`** (`proto/deliverit/location/v1/gps.proto`): `courier_id` (UUID), `lat`, `lng`, `seq` (int64), `ts` (device time).
- **Valid point:** courier ID is a UUID and equals the record key; `lat` within ±85.05112878 (the range Redis GEO accepts) and `lng` within ±180, both finite; `1 ≤ seq ≤ 2^53` (exact in Lua's doubles); `ts` set and at most 1 min in the future. Anything else is invalid: dropped, counted, logged at warn.
- **Redis keys:** `couriers:geo` (GEO set, member = courier ID), `courier:<id>` (hash: `lat`, `lng`, `seq`, `ts` and `last_seen` in Unix ms), `couriers:last_seen` (sorted set, score = last_seen ms; the liveness sweeper in task 4 reads it). `last_seen` is Location's clock, not the device's.
- **Script:** `seq ≤ stored seq` → return 0 (stale), nothing written; else write all three keys, return 1.
- **Redis down:** the point is retried with capped backoff (100ms → 2s) until it works or shutdown; `/readyz` reports Redis. Nothing is skipped silently.
- **Counts:** applied / stale / invalid, as OTel counters `location.gps.points{result}` and in-process for tests.

## Steps

- [ ] 1. `gps.proto`, `make gen`.
- [ ] 2. `platform/redis` (`Connect(url)` with timeouts, `ReadyCheck`) and `platform/redis/redistest` (testcontainers, image equal to compose's).
- [ ] 3. `services/location/internal/positions`: `model.go` (Position, validation), `service.go` (Service.Ingest, Store interface), `store.go` (RedisStore: Lua `Save`, `Get`), `ingest.go` (Kafka consumer). Tests: unit (validation, Ingest), Redis integration (stale, equal, out of order, 20 racing writers, GEO readable), Kafka end to end.
- [ ] 4. `services/location/main.go`: `serve | kafka-init | healthcheck`; probes only (no RPC yet). `main_test.go`.
- [ ] 5. Compose (`location-kafka-init`, `location` :8083), `.env.example`, Makefile `run-location`, depguard `location-boundary` (and Location in the other services' rules), README URLs row.
- [ ] 6. `make lint test test-int`, `make up`, produce points by hand into `courier.gps` and check Redis. Stop for review.

## Out of scope
The WebSocket (task 2), Pub/Sub fan-out and `LocationService` RPCs (task 3), liveness, `location_db` and `couriers.events` (task 4), the fake courier and demos (task 5).
