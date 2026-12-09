import { afterEach, describe, expect, it, vi } from "vitest";
import { ApiError, demoLogin, listDemoUsers } from "./client";

const ops = { id: "0193a1b1-0000-7000-8000-0000000000d1", name: "Ops desk", role: "ops" };

function respond(status: number, body: string, type = "application/json") {
  const fetchMock = vi.fn(async () => new Response(body, { status, headers: { "Content-Type": type } }));
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

describe("api client", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("lists the demo users", async () => {
    const f = respond(200, JSON.stringify({ users: [ops] }));
    await expect(listDemoUsers()).resolves.toEqual([ops]);
    expect(f).toHaveBeenCalledWith("/v1/auth/demo-users", expect.objectContaining({ method: "GET" }));
  });

  it("logs in with the user id", async () => {
    const f = respond(
      200,
      JSON.stringify({ token: "secret-token", tokenType: "Bearer", expiresAt: "2026-12-09T12:00:00Z", user: ops }),
    );
    await expect(demoLogin(ops.id)).resolves.toEqual({
      token: "secret-token",
      expiresAt: "2026-12-09T12:00:00Z",
      user: ops,
    });
    const [url, init] = f.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe("/v1/auth/demo-login");
    expect(init.method).toBe("POST");
    expect(new Headers(init.headers).get("Content-Type")).toBe("application/json");
    expect(JSON.parse(String(init.body))).toEqual({ userId: ops.id });
  });

  it("turns a problem into an ApiError with its code", async () => {
    respond(404, JSON.stringify({ status: 404, code: "not_found", title: "Not Found" }), "application/problem+json");
    const err = await demoLogin("nobody").catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 404, code: "not_found" });
  });

  it("turns a non-JSON error into an ApiError", async () => {
    respond(502, "<html>bad gateway</html>", "text/html");
    const err = await listDemoUsers().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 502 });
  });

  it("turns a network failure into an ApiError with status 0", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Promise.reject(new TypeError("fetch failed"))));
    const err = await listDemoUsers().catch((e: unknown) => e);
    expect(err).toMatchObject({ status: 0 });
  });

  it("never puts a token in an error message", async () => {
    respond(500, JSON.stringify({ token: "secret-token", code: "internal" }), "application/problem+json");
    const err = (await demoLogin(ops.id).catch((e: unknown) => e)) as Error;
    expect(err.message).not.toContain("secret-token");
  });
});
