import type { CourierEvent, CourierPosition, SnapshotFrame, UpdateFrame } from "./frames";

// Ages, in the Gateway's time (SPEC §7.5; api/websocket.md).
export const SUSPECT_AFTER_MS = 30_000;
export const OFFLINE_AFTER_MS = 90_000;
// The snapshot's window: older couriers leave the map, so it shows the same
// couriers before and after a reconnect.
export const FORGET_AFTER_MS = 600_000;

export type CourierState = "live" | "suspect" | "offline";

export type Courier = {
  id: string;
  lat: number;
  lng: number;
  lastSeen: number; // ms since the epoch, the Gateway's clock
  offlineEvent: boolean; // Location said offline, and no newer point since
};

export type CourierFeature = {
  type: "Feature";
  geometry: { type: "Point"; coordinates: [number, number] };
  properties: { id: string; state: CourierState };
};

export type CourierCollection = { type: "FeatureCollection"; features: CourierFeature[] };

// Fleet is what the ops map knows: the newest position of every courier,
// merged from /ws/ops frames. `now` is the Gateway's clock from the latest
// frame, so the browser's own clock never decides a colour.
export class Fleet {
  private couriers = new Map<string, Courier>();
  private frameNow = 0;
  now = 0;

  get size(): number {
    return this.couriers.size;
  }

  // applySnapshot starts over: a new socket's snapshot replaces everything.
  applySnapshot(f: SnapshotFrame): void {
    this.couriers.clear();
    this.setNow(f.now);
    for (const p of f.couriers) this.applyPosition(p);
  }

  applyUpdate(f: UpdateFrame): void {
    this.setNow(f.now);
    for (const p of f.couriers) this.applyPosition(p);
    for (const e of f.events) this.applyEvent(e);
  }

  // tick moves now on by the time since the latest frame arrived (measured
  // with the browser's monotonic clock), so colours keep changing between
  // frames.
  tick(sinceFrameMs: number): void {
    this.now = this.frameNow + Math.max(0, sinceFrameMs);
  }

  stateOf(c: Courier): CourierState {
    if (c.offlineEvent) return "offline";
    const age = this.now - c.lastSeen;
    if (age < SUSPECT_AFTER_MS) return "live";
    if (age < OFFLINE_AFTER_MS) return "suspect";
    return "offline";
  }

  prune(): void {
    for (const [id, c] of this.couriers) {
      if (this.now - c.lastSeen >= FORGET_AFTER_MS) this.couriers.delete(id);
    }
  }

  counts(): Record<CourierState, number> {
    const n = { live: 0, suspect: 0, offline: 0 };
    for (const c of this.couriers.values()) n[this.stateOf(c)]++;
    return n;
  }

  toGeoJSON(): CourierCollection {
    const features: CourierFeature[] = [];
    for (const c of this.couriers.values()) {
      features.push({
        type: "Feature",
        geometry: { type: "Point", coordinates: [c.lng, c.lat] },
        properties: { id: c.id, state: this.stateOf(c) },
      });
    }
    return { type: "FeatureCollection", features };
  }

  private setNow(iso: string): void {
    this.frameNow = Date.parse(iso);
    this.now = this.frameNow;
  }

  // The newest lastSeen wins: an update can repeat what the snapshot had.
  private applyPosition(p: CourierPosition): void {
    const lastSeen = Date.parse(p.lastSeen);
    if (Number.isNaN(lastSeen)) return;
    const known = this.couriers.get(p.courierId);
    if (known && lastSeen <= known.lastSeen) return;
    this.couriers.set(p.courierId, { id: p.courierId, lat: p.lat, lng: p.lng, lastSeen, offlineEvent: false });
  }

  // Events show Location's decision at once. One older than the courier's
  // latest point is stale; an online event for an unknown courier has no
  // position to draw.
  private applyEvent(e: CourierEvent): void {
    const c = this.couriers.get(e.courierId);
    const lastSeen = Date.parse(e.lastSeen);
    if (!c || Number.isNaN(lastSeen) || lastSeen < c.lastSeen) return;
    c.offlineEvent = e.type === "courier.offline";
  }
}
