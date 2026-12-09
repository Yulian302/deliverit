import { beforeEach, describe, expect, it } from "vitest";
import { clearSession, loadSession, saveSession, type Session } from "./session";

const KEY = "deliverit.session";

function memoryStorage(): Storage {
  const m = new Map<string, string>();
  return {
    get length() {
      return m.size;
    },
    clear: () => m.clear(),
    getItem: (k) => m.get(k) ?? null,
    key: (i) => [...m.keys()][i] ?? null,
    removeItem: (k) => void m.delete(k),
    setItem: (k, v) => void m.set(k, String(v)),
  };
}

const session: Session = {
  token: "tok",
  expiresAt: "2026-12-09T12:00:00Z",
  user: { id: "0193a1b1-0000-7000-8000-0000000000d1", name: "Ops desk", role: "ops" },
};
const before = new Date("2026-12-09T11:00:00Z");

describe("session", () => {
  beforeEach(() => {
    globalThis.localStorage = memoryStorage();
  });

  it("returns what was saved", () => {
    saveSession(session);
    expect(loadSession(before)).toEqual(session);
  });

  it("treats an expired session as none", () => {
    saveSession(session);
    expect(loadSession(new Date(Date.parse(session.expiresAt) + 1))).toBeNull();
    expect(loadSession(new Date(session.expiresAt))).toBeNull();
  });

  it("treats unreadable JSON as none", () => {
    localStorage.setItem(KEY, "not json");
    expect(loadSession(before)).toBeNull();
  });

  it("treats a session without a token as none", () => {
    localStorage.setItem(KEY, JSON.stringify({ ...session, token: undefined }));
    expect(loadSession(before)).toBeNull();
  });

  it("treats an unparseable expiry as none", () => {
    localStorage.setItem(KEY, JSON.stringify({ ...session, expiresAt: "soon" }));
    expect(loadSession(before)).toBeNull();
  });

  it("forgets the session on clear", () => {
    saveSession(session);
    clearSession();
    expect(loadSession(before)).toBeNull();
  });
});
