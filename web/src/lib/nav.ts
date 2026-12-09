// safeNext turns a login page's ?next= into a path on this site, or "/ops".
// Prefix checks aren't enough: browsers read "/\evil.example" and
// "/<tab>/evil.example" as "//evil.example", another host. So the value is
// resolved the way the browser would resolve it, and kept only if it stays
// on our origin.
export function safeNext(next: string | null, origin: string): string {
  if (!next || !next.startsWith("/")) return "/ops";
  let u: URL;
  try {
    u = new URL(next, origin);
  } catch {
    return "/ops";
  }
  return u.origin === origin ? u.pathname + u.search + u.hash : "/ops";
}
