"use client";

import { useRouter } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { ApiError, demoLogin, listDemoUsers, type User } from "@/lib/api/client";
import { safeNext } from "@/lib/nav";
import { clearSession, saveSession } from "@/lib/session";
import { useSession } from "@/lib/useSession";
import styles from "./login.module.css";

// Roles in the order the page shows them, with their group titles.
const groups: { role: User["role"]; title: string }[] = [
  { role: "ops", title: "Ops" },
  { role: "customer", title: "Customers" },
  { role: "restaurant", title: "Restaurants" },
  { role: "courier", title: "Couriers" },
];

function describe(err: unknown): string {
  if (err instanceof ApiError) {
    return err.status === 0 ? "Couldn't reach the Gateway." : `Couldn't reach the Gateway (HTTP ${err.status}).`;
  }
  return "Something went wrong.";
}

export default function LoginPage() {
  const router = useRouter();
  const [users, setUsers] = useState<User[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const session = useSession();
  // Ops users are sent to the map; everyone else sees who they are.
  const signedIn = session && session.user.role !== "ops" ? session : null;

  const fetchUsers = useCallback(() => {
    listDemoUsers().then(setUsers, (err: unknown) => setError(describe(err)));
  }, []);

  useEffect(fetchUsers, [fetchUsers]);

  function retry() {
    setError(null);
    fetchUsers();
  }

  async function signIn(u: User) {
    setBusy(u.id);
    setError(null);
    try {
      const s = await demoLogin(u.id);
      saveSession(s);
      if (s.user.role === "ops") {
        router.push(safeNext(new URLSearchParams(window.location.search).get("next"), window.location.origin));
      }
    } catch (err) {
      setError(describe(err));
    } finally {
      setBusy(null);
    }
  }

  function signOut() {
    clearSession();
  }

  return (
    <main className={styles.page}>
      <h1 className={styles.title}>DeliverIt</h1>
      <p className={styles.lead}>Pick a demo user. There are no passwords: this is a demo.</p>

      {signedIn && (
        <div className={styles.notice}>
          Signed in as <strong>{signedIn.user.name ?? signedIn.user.id}</strong>. The {signedIn.user.role} view arrives in
          a later slice.{" "}
          <button className={styles.link} onClick={signOut}>
            Sign out
          </button>
        </div>
      )}

      {error && (
        <div className={styles.error} role="alert">
          {error}{" "}
          <button className={styles.link} onClick={retry}>
            Retry
          </button>
        </div>
      )}

      {!users && !error && <p className={styles.lead}>Loading users…</p>}

      {users &&
        groups.map(({ role, title }) => {
          const inGroup = users.filter((u) => u.role === role);
          if (inGroup.length === 0) return null;
          return (
            <section key={role} className={styles.group}>
              <h2>{title}</h2>
              <ul>
                {inGroup.map((u) => (
                  <li key={u.id}>
                    <button className={styles.user} onClick={() => signIn(u)} disabled={busy !== null}>
                      <span>{u.name ?? u.id}</span>
                      <span className={styles.role}>{busy === u.id ? "signing in…" : u.role}</span>
                    </button>
                  </li>
                ))}
              </ul>
            </section>
          );
        })}
    </main>
  );
}
