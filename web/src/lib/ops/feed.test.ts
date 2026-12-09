import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { OpsFeed, type FeedStatus } from "./feed";
import type { Frame } from "./frames";

class FakeSocket {
  static all: FakeSocket[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((e: { data: string }) => void) | null = null;
  onclose: ((e: { code: number }) => void) | null = null;
  onerror: (() => void) | null = null;
  closedByClient = false;
  constructor(
    readonly url: string,
    readonly protocols: string[],
  ) {
    FakeSocket.all.push(this);
  }
  close() {
    this.closedByClient = true;
  }
  open() {
    this.onopen?.();
  }
  message(obj: unknown) {
    this.onmessage?.({ data: typeof obj === "string" ? obj : JSON.stringify(obj) });
  }
  closeWith(code: number) {
    this.onclose?.({ code });
  }
}

const snapshot = { type: "snapshot", now: "2026-12-09T10:00:00.000Z", complete: true, truncated: false, couriers: [] };
const update = { type: "update", now: "2026-12-09T10:00:01.000Z", couriers: [], events: [] };

function start(token: () => string | null = () => "tok") {
  const frames: Frame[] = [];
  const statuses: FeedStatus[] = [];
  const onExpired = vi.fn();
  const feed = new OpsFeed({
    url: "ws://gw/ws/ops",
    token,
    onFrame: (f) => frames.push(f),
    onStatus: (s) => statuses.push(s),
    onExpired,
    WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
    random: () => 0.5,
  });
  feed.start();
  return { feed, frames, statuses, onExpired };
}

const last = () => FakeSocket.all[FakeSocket.all.length - 1];

describe("OpsFeed", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    FakeSocket.all = [];
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  it("opens with the bearer subprotocol and goes live on the snapshot", () => {
    const { statuses, frames } = start();
    expect(last().url).toBe("ws://gw/ws/ops");
    expect(last().protocols).toEqual(["bearer", "tok"]);
    last().open();
    last().message(snapshot);
    expect(statuses).toEqual(["connecting", "live"]);
    expect(frames).toHaveLength(1);
  });

  it("reconnects with backoff after 1006", () => {
    const { statuses } = start();
    last().closeWith(1006);
    expect(statuses.at(-1)).toBe("reconnecting");
    vi.advanceTimersByTime(999);
    expect(FakeSocket.all).toHaveLength(1);
    vi.advanceTimersByTime(1);
    expect(FakeSocket.all).toHaveLength(2);
    last().closeWith(1006);
    vi.advanceTimersByTime(1999);
    expect(FakeSocket.all).toHaveLength(2);
    vi.advanceTimersByTime(1);
    expect(FakeSocket.all).toHaveLength(3);
  });

  it("resets the backoff after a snapshot", () => {
    start();
    last().closeWith(1006);
    vi.advanceTimersByTime(1000);
    last().closeWith(1006);
    vi.advanceTimersByTime(2000);
    last().message(snapshot);
    last().closeWith(1006);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.all).toHaveLength(4);
  });

  it("caps the backoff at 30s", () => {
    start();
    for (let i = 0; i < 8; i++) {
      last().closeWith(1006);
      vi.advanceTimersByTime(30_000);
    }
    const n = FakeSocket.all.length;
    last().closeWith(1006);
    vi.advanceTimersByTime(29_999);
    expect(FakeSocket.all).toHaveLength(n);
    vi.advanceTimersByTime(1);
    expect(FakeSocket.all).toHaveLength(n + 1);
  });

  it.each([1012, 1013])("reconnects after %i", (code) => {
    start();
    last().closeWith(code);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.all).toHaveLength(2);
  });

  it("4001 ends the feed and calls onExpired", () => {
    const { statuses, onExpired } = start();
    last().closeWith(4001);
    vi.advanceTimersByTime(60_000);
    expect(FakeSocket.all).toHaveLength(1);
    expect(onExpired).toHaveBeenCalledOnce();
    expect(statuses.at(-1)).toBe("expired");
  });

  it("cuts a handshake that hangs for 10s", () => {
    start();
    vi.advanceTimersByTime(10_000);
    expect(FakeSocket.all[0].closedByClient).toBe(true);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.all).toHaveLength(2);
  });

  it("treats no frame for 10s as a dead feed", () => {
    start();
    last().open();
    last().message(snapshot);
    vi.advanceTimersByTime(9_999);
    last().message(update); // a frame restarts the watch
    vi.advanceTimersByTime(9_999);
    expect(last().closedByClient).toBe(false);
    vi.advanceTimersByTime(1);
    const dead = last();
    expect(dead.closedByClient).toBe(true);
    dead.closeWith(1006); // the browser's close event follows
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.all).toHaveLength(2);
  });

  it("reconnects once even if the dead socket never reports its close", () => {
    start();
    last().open();
    vi.advanceTimersByTime(10_000);
    vi.advanceTimersByTime(1000);
    expect(FakeSocket.all).toHaveLength(2);
    last().message(snapshot);
    FakeSocket.all[0].closeWith(1006); // late close of the old socket
    vi.advanceTimersByTime(5_000); // past any backoff, short of the watchdog
    expect(FakeSocket.all).toHaveLength(2);
  });

  it("asks for the token on every connect, and a missing one means expired", () => {
    let token: string | null = "tok";
    const { onExpired } = start(() => token);
    token = null;
    last().closeWith(1006);
    vi.advanceTimersByTime(60_000);
    expect(FakeSocket.all).toHaveLength(1);
    expect(onExpired).toHaveBeenCalledOnce();
  });

  it("close() stops reconnects and timers", () => {
    const { feed, statuses } = start();
    last().open();
    feed.close();
    expect(last().closedByClient).toBe(true);
    last().closeWith(1006);
    vi.advanceTimersByTime(60_000);
    expect(FakeSocket.all).toHaveLength(1);
    expect(vi.getTimerCount()).toBe(0);
    expect(statuses.at(-1)).toBe("closed");
  });

  it("ignores frames it can't read", () => {
    const { frames } = start();
    last().open();
    last().message("not json");
    last().message({ type: "nope" });
    expect(frames).toHaveLength(0);
    expect(last().closedByClient).toBe(false);
  });
});
