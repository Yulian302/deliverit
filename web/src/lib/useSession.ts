"use client";

import { useMemo, useSyncExternalStore } from "react";
import { parseSession, readSessionRaw, subscribeSession, type Session } from "./session";

// useSession is the signed-in session, kept up to date when this tab or
// another one signs in or out. On the server (and in the first render after
// hydration) it is undefined: "not known yet", as opposed to null, "nobody".
export function useSession(): Session | null | undefined {
  const raw = useSyncExternalStore(subscribeSession, readSessionRaw, () => undefined);
  return useMemo(() => (raw === undefined ? undefined : parseSession(raw)), [raw]);
}
