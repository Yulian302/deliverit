"use client";

import dynamic from "next/dynamic";
import { useRouter } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { OpsFeed, type FeedStatus } from "@/lib/ops/feed";
import { Fleet, type CourierCollection, type CourierState } from "@/lib/ops/fleet";
import type { Frame } from "@/lib/ops/frames";
import { clearSession, loadSession } from "@/lib/session";
import { useSession } from "@/lib/useSession";
import styles from "./ops.module.css";

// MapLibre needs `window`: load it only in the browser.
const OpsMap = dynamic(() => import("./OpsMap"), { ssr: false });

const WS_URL = process.env.NEXT_PUBLIC_WS_URL ?? "ws://localhost:8080";
const GRAFANA_URL = process.env.NEXT_PUBLIC_GRAFANA_URL ?? "http://localhost:3000";
const LOGIN = "/login?next=/ops";

const statusText: Record<FeedStatus, string> = {
  connecting: "Connecting…",
  live: "Live",
  reconnecting: "Reconnecting…",
  expired: "Session expired",
  closed: "Closed",
};

const stateText: Record<CourierState, string> = { live: "Live", suspect: "Suspect", offline: "Offline" };

const empty: CourierCollection = { type: "FeatureCollection", features: [] };

export default function OpsView() {
  const router = useRouter();
  const session = useSession();
  const isOps = session?.user.role === "ops";

  const fleet = useRef(new Fleet());
  const frameAt = useRef(0); // performance.now() when the latest frame arrived
  const [data, setData] = useState<CourierCollection>(empty);
  const [counts, setCounts] = useState<Record<CourierState, number>>({ live: 0, suspect: 0, offline: 0 });
  const [status, setStatus] = useState<FeedStatus>("connecting");
  const [snapshot, setSnapshot] = useState<{ complete: boolean; truncated: boolean } | null>(null);
  const [sinceFrame, setSinceFrame] = useState<number | null>(null);
  const [mapError, setMapError] = useState<string | null>(null);

  // Not signed in, or not ops: back to the login page. undefined means the
  // session isn't known yet (the first render), so wait.
  useEffect(() => {
    if (session === undefined) return;
    if (!isOps) router.replace(LOGIN);
  }, [session, isOps, router]);

  useEffect(() => {
    if (!isOps) return;
    const f = fleet.current;

    // One redraw per frame and per tick: the fleet lives outside React, and
    // only the GeoJSON and the counters are React state.
    const publish = () => {
      f.prune();
      setData(f.toGeoJSON());
      setCounts(f.counts());
    };

    const feed = new OpsFeed({
      url: `${WS_URL}/ws/ops`,
      // Checked on every connect, so an expired session isn't retried.
      token: () => loadSession()?.token ?? null,
      onStatus: setStatus,
      onExpired: () => {
        clearSession();
        router.replace(LOGIN);
      },
      onFrame: (frame: Frame) => {
        frameAt.current = performance.now();
        if (frame.type === "snapshot") {
          f.applySnapshot(frame);
          setSnapshot({ complete: frame.complete, truncated: frame.truncated });
        } else {
          f.applyUpdate(frame);
        }
        setSinceFrame(0);
        publish();
      },
    });
    feed.start();

    // Ages keep growing between frames: re-colour every second. Nothing to
    // do while the tab is hidden; the next frame catches up.
    const ticker = setInterval(() => {
      if (document.hidden || frameAt.current === 0) return;
      const since = performance.now() - frameAt.current;
      f.tick(since);
      setSinceFrame(since);
      publish();
    }, 1000);

    return () => {
      clearInterval(ticker);
      feed.close();
    };
  }, [isOps, router]);

  if (!isOps) return null;

  function signOut() {
    clearSession();
    router.replace("/login");
  }

  return (
    <div className={styles.layout}>
      <div className={styles.map}>
        <OpsMap data={data} onError={setMapError} />
        {mapError && (
          <div className={styles.banner} role="alert">
            {mapError}
          </div>
        )}
      </div>
      <aside className={styles.panel}>
        <header className={styles.header}>
          <h1>Ops map</h1>
          <span className={`${styles.status} ${status === "live" ? styles.ok : styles.warn}`}>{statusText[status]}</span>
        </header>

        <ul className={styles.counts}>
          {(Object.keys(stateText) as CourierState[]).map((s) => (
            <li key={s}>
              <span className={styles.dot} style={{ background: `var(--${s})` }} />
              <span>{stateText[s]}</span>
              <strong>{counts[s]}</strong>
            </li>
          ))}
        </ul>
        <p className={styles.muted}>Live: GPS in the last 30s. Suspect: 30–90s. Offline: over 90s.</p>

        {snapshot && !snapshot.complete && (
          <p className={styles.note}>Snapshot incomplete: Location didn&apos;t answer; filling from live updates.</p>
        )}
        {snapshot?.truncated && <p className={styles.note}>More than 5,000 couriers; some are missing.</p>}

        <p className={styles.muted}>
          {sinceFrame === null ? "Waiting for the first frame…" : `Last frame ${Math.floor(sinceFrame / 1000)}s ago`}
        </p>

        <nav className={styles.links}>
          <a href={`${GRAFANA_URL}/explore`} target="_blank" rel="noreferrer">
            Grafana: metrics, traces, logs
          </a>
        </nav>

        <footer className={styles.footer}>
          <span className={styles.muted}>{session.user.name ?? session.user.id}</span>
          <button className={styles.link} onClick={signOut}>
            Sign out
          </button>
        </footer>
      </aside>
    </div>
  );
}
