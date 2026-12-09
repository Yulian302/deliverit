import type { Session } from "../session";
import type { components, paths } from "./schema";

// The Gateway's public API, typed from api/openapi.yaml (`npm run gen:api`).
// Calls go to /v1/... on the web app's own origin; Next forwards them to
// the Gateway (next.config.ts).

export type User = components["schemas"]["User"];
type DemoUsers = paths["/v1/auth/demo-users"]["get"]["responses"]["200"]["content"]["application/json"];
type Login = paths["/v1/auth/demo-login"]["post"]["responses"]["200"]["content"]["application/json"];

// ApiError is any failed call. status is 0 when the Gateway couldn't be
// reached at all; code is the problem+json `code`, when there is one. The
// message never includes the response body, so a token can't leak into it.
export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code?: string,
  ) {
    super(status === 0 ? "couldn't reach the Gateway" : `the Gateway answered HTTP ${status}${code ? ` (${code})` : ""}`);
    this.name = "ApiError";
  }
}

export async function listDemoUsers(): Promise<User[]> {
  const body = await call<DemoUsers>("/v1/auth/demo-users", { method: "GET" });
  return body.users;
}

export async function demoLogin(userId: string): Promise<Session> {
  const body = await call<Login>("/v1/auth/demo-login", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ userId }),
  });
  return { token: body.token, expiresAt: body.expiresAt, user: body.user };
}

async function call<T>(path: string, init: RequestInit): Promise<T> {
  let res: Response;
  try {
    res = await fetch(path, { ...init, cache: "no-store" });
  } catch {
    throw new ApiError(0);
  }
  if (!res.ok) throw new ApiError(res.status, await problemCode(res));
  return (await res.json()) as T;
}

async function problemCode(res: Response): Promise<string | undefined> {
  try {
    const p = (await res.json()) as { code?: unknown };
    return typeof p.code === "string" ? p.code : undefined;
  } catch {
    return undefined;
  }
}
