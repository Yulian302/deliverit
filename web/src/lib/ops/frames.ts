// The frames /ws/ops sends, as api/websocket.md describes them. Times are
// RFC 3339 strings in UTC, all from the Gateway's clock except `ts`.

export type CourierPosition = {
  courierId: string;
  lat: number;
  lng: number;
  seq: number;
  ts: string; // when the phone took the reading (the phone's clock)
  lastSeen: string; // when the Gateway received it
};

export type CourierEvent = {
  type: "courier.online" | "courier.offline";
  courierId: string;
  lastSeen: string;
};

export type SnapshotFrame = {
  type: "snapshot";
  now: string;
  complete: boolean;
  truncated: boolean;
  couriers: CourierPosition[];
};

export type UpdateFrame = {
  type: "update";
  now: string;
  couriers: CourierPosition[];
  events: CourierEvent[];
};

export type Frame = SnapshotFrame | UpdateFrame;

// parseFrame reads one text frame, or returns null for anything that isn't
// a frame this client understands. A bad frame is skipped, never fatal.
export function parseFrame(data: string): Frame | null {
  let v: unknown;
  try {
    v = JSON.parse(data);
  } catch {
    return null;
  }
  if (typeof v !== "object" || v === null) return null;
  const f = v as Record<string, unknown>;
  if (typeof f.now !== "string" || Number.isNaN(Date.parse(f.now)) || !Array.isArray(f.couriers)) return null;
  if (f.type === "snapshot") return f as unknown as SnapshotFrame;
  if (f.type === "update" && Array.isArray(f.events)) return f as unknown as UpdateFrame;
  return null;
}
