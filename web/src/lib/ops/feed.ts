import { parseFrame, type Frame } from "./frames";

// No frame for this long means the feed is dead (the server sends one at
// least every 5s): close and reconnect.
export const FEED_DEAD_AFTER_MS = 10_000;
export const BACKOFF_MIN_MS = 1_000;
export const BACKOFF_MAX_MS = 30_000;
// The Gateway closes with 4001 when the token expires.
const TOKEN_EXPIRED = 4001;

export type FeedStatus = "connecting" | "live" | "reconnecting" | "expired" | "closed";

export type OpsFeedOptions = {
  url: string;
  // Asked on every connect: null means the session is gone or expired.
  token: () => string | null;
  onFrame: (f: Frame) => void;
  onStatus: (s: FeedStatus) => void;
  onExpired: () => void;
  WebSocketImpl?: typeof WebSocket;
  random?: () => number;
};

// OpsFeed keeps one /ws/ops socket open: it reconnects with backoff after
// any close except a token expiry, and treats a silent socket as dead.
export class OpsFeed {
  private ws: WebSocket | null = null;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private deadTimer: ReturnType<typeof setTimeout> | null = null;
  private backoff = BACKOFF_MIN_MS;
  private closed = false;
  private readonly WS: typeof WebSocket;
  private readonly random: () => number;

  constructor(private readonly o: OpsFeedOptions) {
    this.WS = o.WebSocketImpl ?? WebSocket;
    this.random = o.random ?? Math.random;
  }

  start(): void {
    this.connect("connecting");
  }

  // close stops for good: no reconnects, no timers. Safe to call twice
  // (React StrictMode runs effect cleanups an extra time in dev).
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.clearTimers();
    this.dropSocket();
    this.o.onStatus("closed");
  }

  private connect(status: FeedStatus): void {
    if (this.closed) return;
    const token = this.o.token();
    if (!token) {
      this.expire();
      return;
    }
    this.o.onStatus(status);
    const ws = new this.WS(this.o.url, ["bearer", token]);
    this.ws = ws;
    // The watch starts now, so a handshake that hangs is cut too.
    this.watch();
    ws.onopen = () => this.watch();
    ws.onmessage = (e: MessageEvent) => {
      if (typeof e.data !== "string") return;
      this.watch();
      const f = parseFrame(e.data);
      if (!f) return;
      if (f.type === "snapshot") {
        this.backoff = BACKOFF_MIN_MS;
        this.o.onStatus("live");
      }
      this.o.onFrame(f);
    };
    ws.onclose = (e: CloseEvent) => {
      this.ws = null;
      this.clearTimers();
      if (e.code === TOKEN_EXPIRED) this.expire();
      else this.retry();
    };
  }

  // watch (re)starts the dead-feed timer: every frame proves it's alive.
  private watch(): void {
    if (this.deadTimer) clearTimeout(this.deadTimer);
    this.deadTimer = setTimeout(() => {
      this.deadTimer = null;
      // Don't wait for the browser to report the close: it can take long
      // on a dead network. Forget the socket and reconnect now.
      this.dropSocket();
      this.retry();
    }, FEED_DEAD_AFTER_MS);
  }

  private retry(): void {
    if (this.closed) return;
    this.o.onStatus("reconnecting");
    const delay = this.backoff * (0.8 + 0.4 * this.random());
    this.backoff = Math.min(this.backoff * 2, BACKOFF_MAX_MS);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      this.connect("reconnecting");
    }, delay);
  }

  private expire(): void {
    this.closed = true;
    this.clearTimers();
    this.o.onStatus("expired");
    this.o.onExpired();
  }

  // dropSocket closes the current socket and stops listening to it, so a
  // late close event can't start a second reconnect.
  private dropSocket(): void {
    const ws = this.ws;
    if (!ws) return;
    this.ws = null;
    ws.onopen = ws.onmessage = ws.onclose = null;
    ws.close();
  }

  private clearTimers(): void {
    if (this.retryTimer) clearTimeout(this.retryTimer);
    if (this.deadTimer) clearTimeout(this.deadTimer);
    this.retryTimer = this.deadTimer = null;
  }
}
