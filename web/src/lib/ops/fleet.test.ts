import { describe, expect, it } from "vitest";
import { Fleet } from "./fleet";
import { parseFrame, type CourierPosition, type SnapshotFrame, type UpdateFrame } from "./frames";

const T0 = Date.parse("2026-12-09T10:00:00.000Z");
const iso = (ms: number) => new Date(T0 + ms).toISOString();

function pos(id: string, lastSeenMs: number, lat = 50.45, lng = 30.52): CourierPosition {
  return { courierId: id, lat, lng, seq: lastSeenMs, ts: iso(lastSeenMs), lastSeen: iso(lastSeenMs) };
}
function snapshot(nowMs: number, couriers: CourierPosition[]): SnapshotFrame {
  return { type: "snapshot", now: iso(nowMs), complete: true, truncated: false, couriers };
}
function update(nowMs: number, couriers: CourierPosition[], events: UpdateFrame["events"] = []): UpdateFrame {
  return { type: "update", now: iso(nowMs), couriers, events };
}

describe("Fleet", () => {
  it("snapshot replaces the fleet", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(0, [pos("a", 0), pos("b", 0)]));
    f.applySnapshot(snapshot(1000, [pos("c", 1000)]));
    expect(f.size).toBe(1);
    expect(f.toGeoJSON().features.map((x) => x.properties.id)).toEqual(["c"]);
  });

  it("update keeps the newest lastSeen", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(5000, [pos("a", 5000, 50.45, 30.52)]));
    f.applyUpdate(update(6000, [pos("a", 4000, 50.0, 30.0)]));
    expect(f.toGeoJSON().features[0].geometry.coordinates).toEqual([30.52, 50.45]);
    f.applyUpdate(update(7000, [pos("a", 7000, 50.46, 30.53)]));
    expect(f.toGeoJSON().features[0].geometry.coordinates).toEqual([30.53, 50.46]);
  });

  it("colours by age", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(100_000, [pos("live", 100_000 - 29_999), pos("s1", 100_000 - 30_000), pos("s2", 100_000 - 89_999), pos("off", 100_000 - 90_000)]));
    const state = Object.fromEntries(f.toGeoJSON().features.map((x) => [x.properties.id, x.properties.state]));
    expect(state).toEqual({ live: "live", s1: "suspect", s2: "suspect", off: "offline" });
  });

  it("an offline event turns a courier offline at once, until a newer position", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(10_000, [pos("a", 0)]));
    f.applyUpdate(update(11_000, [], [{ type: "courier.offline", courierId: "a", lastSeen: iso(0) }]));
    expect(f.counts()).toEqual({ live: 0, suspect: 0, offline: 1 });
    f.applyUpdate(update(12_000, [pos("a", 12_000)]));
    expect(f.counts()).toEqual({ live: 1, suspect: 0, offline: 0 });
  });

  it("ignores an offline event older than the courier's lastSeen", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(10_000, [pos("a", 10_000)]));
    f.applyUpdate(update(11_000, [], [{ type: "courier.offline", courierId: "a", lastSeen: iso(5000) }]));
    expect(f.counts()).toEqual({ live: 1, suspect: 0, offline: 0 });
  });

  it("an online event clears an offline one with the same lastSeen or newer", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(10_000, [pos("a", 10_000)]));
    f.applyUpdate(update(11_000, [], [{ type: "courier.offline", courierId: "a", lastSeen: iso(10_000) }]));
    f.applyUpdate(update(12_000, [], [{ type: "courier.online", courierId: "a", lastSeen: iso(10_000) }]));
    expect(f.counts()).toEqual({ live: 1, suspect: 0, offline: 0 });
  });

  it("ignores an online event for an unknown courier", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(0, []));
    f.applyUpdate(update(1000, [], [{ type: "courier.online", courierId: "x", lastSeen: iso(1000) }]));
    expect(f.size).toBe(0);
  });

  it("prune forgets couriers not seen for 10 minutes", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(600_000, [pos("old", 0), pos("recent", 1)]));
    f.prune();
    expect(f.toGeoJSON().features.map((x) => x.properties.id)).toEqual(["recent"]);
  });

  it("counts and toGeoJSON agree", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(100_000, [pos("a", 100_000, 50.4, 30.5), pos("b", 50_000), pos("c", 0)]));
    expect(f.counts()).toEqual({ live: 1, suspect: 1, offline: 1 });
    const a = f.toGeoJSON().features.find((x) => x.properties.id === "a")!;
    expect(a).toEqual({
      type: "Feature",
      geometry: { type: "Point", coordinates: [30.5, 50.4] },
      properties: { id: "a", state: "live" },
    });
  });

  it("tick moves now on from the last frame", () => {
    const f = new Fleet();
    f.applySnapshot(snapshot(0, [pos("a", 0)]));
    f.tick(31_000);
    expect(f.counts().suspect).toBe(1);
    f.tick(1000); // measured from the frame, not added up
    expect(f.counts().live).toBe(1);
  });
});

describe("parseFrame", () => {
  it("rejects what isn't a frame", () => {
    expect(parseFrame("{")).toBeNull();
    expect(parseFrame('{"type":"nope"}')).toBeNull();
    expect(parseFrame("null")).toBeNull();
    expect(parseFrame('{"type":"update","now":"x"}')).toBeNull();
  });

  it("accepts a snapshot and an update", () => {
    expect(parseFrame(JSON.stringify(snapshot(0, [pos("a", 0)])))?.type).toBe("snapshot");
    expect(parseFrame(JSON.stringify(update(0, [], [])))?.type).toBe("update");
  });
});
