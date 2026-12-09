import { describe, expect, it } from "vitest";
import { safeNext } from "./nav";

const origin = "http://localhost:3001";

describe("safeNext", () => {
  it.each([
    ["/ops", "/ops"],
    ["/ops?x=1#y", "/ops?x=1#y"],
  ])("keeps a path on this site: %s", (next, want) => {
    expect(safeNext(next, origin)).toBe(want);
  });

  it.each([null, "", "//evil.example", "/\\evil.example", "/\t/evil.example", "https://evil.example/ops", "javascript:alert(1)", "ops"])(
    "falls back to /ops for %j",
    (next) => {
      expect(safeNext(next, origin)).toBe("/ops");
    },
  );
});
