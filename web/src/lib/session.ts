import type { User } from "./api/client";

// Session is who is signed in: the Gateway's token and what came with it.
// It lives in localStorage because the WebSocket needs the token in
// JavaScript (the "bearer, <token>" subprotocol); an httpOnly cookie couldn't
// be read. Fine for a demo with no passwords; see the README's security note.
export type Session = { token: string; expiresAt: string; user: User };

const KEY = "deliverit.session";
// Fired on this tab's window when the session changes; other tabs get the
// browser's own "storage" event.
const CHANGED = "deliverit:session";

export function saveSession(s: Session): void {
  localStorage.setItem(KEY, JSON.stringify(s));
  notify();
}

// loadSession returns the stored session, or null when there is none, it
// can't be read, or it has expired: all three mean "sign in again".
export function loadSession(now: Date = new Date()): Session | null {
  return parseSession(readSessionRaw(), now);
}

export function clearSession(): void {
  localStorage.removeItem(KEY);
  notify();
}

// readSessionRaw and subscribeSession let React read the session with
// useSyncExternalStore (see useSession): the raw string is a stable snapshot.
export function readSessionRaw(): string | null {
  return localStorage.getItem(KEY);
}

export function subscribeSession(onChange: () => void): () => void {
  window.addEventListener("storage", onChange);
  window.addEventListener(CHANGED, onChange);
  return () => {
    window.removeEventListener("storage", onChange);
    window.removeEventListener(CHANGED, onChange);
  };
}

export function parseSession(raw: string | null, now: Date = new Date()): Session | null {
  let s: unknown;
  try {
    s = JSON.parse(raw ?? "null");
  } catch {
    return null;
  }
  if (!isSession(s)) return null;
  const expires = Date.parse(s.expiresAt);
  if (Number.isNaN(expires) || expires <= now.getTime()) return null;
  return s;
}

function notify() {
  if (typeof window !== "undefined") window.dispatchEvent(new Event(CHANGED));
}

function isSession(v: unknown): v is Session {
  if (typeof v !== "object" || v === null) return false;
  const s = v as Record<string, unknown>;
  const u = s.user as Record<string, unknown> | undefined;
  return (
    typeof s.token === "string" &&
    s.token !== "" &&
    typeof s.expiresAt === "string" &&
    typeof u === "object" &&
    u !== null &&
    typeof u.id === "string" &&
    typeof u.role === "string"
  );
}
