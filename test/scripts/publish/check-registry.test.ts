import { describe, expect, it } from "vitest";

import { isPublished } from "../../../scripts/publish/check-registry.ts";

describe("isPublished", () => {
  it("reads a version npm returns as published", () => {
    expect(isPublished({ status: 0, stdout: "0.0.20\n", stderr: "" }, "0.0.20")).toBe(true);
  });

  it("reads an empty answer, npm's reply for a missing version of a known package, as unpublished", () => {
    expect(isPublished({ status: 0, stdout: "\n", stderr: "" }, "0.0.20")).toBe(false);
  });

  it("reads E404, npm's reply for an unknown package, as unpublished", () => {
    expect(
      isPublished({ status: 1, stdout: "", stderr: "npm error code E404\nnpm error 404 Not Found" }, "0.0.20"),
    ).toBe(false);
  });

  it("fails on any other answer", () => {
    expect(() => isPublished({ status: 0, stdout: "0.0.2\n", stderr: "" }, "0.0.20")).toThrow(
      "unexpected registry response",
    );
  });

  it("fails closed on a registry error, without repeating its text", () => {
    const view = { status: 1, stdout: "", stderr: "npm error code ETIMEDOUT secret-looking detail" };
    expect(() => isPublished(view, "0.0.20")).toThrow(
      new Error("unexpected npm registry failure while checking the version; rerun after checking registry status"),
    );
    expect(() => isPublished({ status: null, stdout: "", stderr: "" }, "0.0.20")).toThrow(
      "unexpected npm registry failure",
    );
  });
});
