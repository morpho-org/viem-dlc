import { describe, expect, it } from "vitest";

import { gateReleaseCommit, type ReleaseRef } from "../../../scripts/publish/gate-release-commit.ts";
import type { Git } from "../../../scripts/publish/workflow.ts";

const SHA = "a".repeat(40);
const OLDER = "c".repeat(40);
const SOURCE = "b".repeat(40);

const ref: ReleaseRef = { refType: "tag", refName: "v0.0.20", inputTag: "", eventSha: SHA };

function fakeGit(overrides: Readonly<Record<string, string | undefined>> = {}): Git {
  const answers: Record<string, string | undefined> = {
    "rev-parse --verify --quiet refs/tags/v0.0.20^{commit}": SHA,
    "rev-list --first-parent origin/main": `${SHA}\n${OLDER}`,
    [`log -1 --format=%(trailers:key=Source-Commit,valueonly) ${SHA}`]: SOURCE,
    [`show ${SHA}:package.json`]: JSON.stringify({ name: "@morpho-org/viem-dlc", version: "0.0.20" }),
    ...overrides,
  };
  return (args) => answers[args.join(" ")];
}

describe("gateReleaseCommit", () => {
  it("accepts a release tag on a synced first-parent main commit", () => {
    expect(gateReleaseCommit(ref, fakeGit())).toEqual({ sha: SHA, tag: "v0.0.20", version: "0.0.20" });
  });

  it("accepts a manual run whose tag input confirms the ref", () => {
    expect(gateReleaseCommit({ ...ref, inputTag: "v0.0.20" }, fakeGit()).tag).toBe("v0.0.20");
  });

  it("refuses a branch ref", () => {
    expect(() => gateReleaseCommit({ ...ref, refType: "branch", refName: "main" }, fakeGit())).toThrow(
      "branch main is not a v* release tag",
    );
  });

  it("refuses a tag that isn't a v* tag", () => {
    expect(() => gateReleaseCommit({ ...ref, refName: "0.0.20" }, fakeGit())).toThrow("is not a v* release tag");
  });

  it("refuses a tag input that differs from the ref", () => {
    expect(() => gateReleaseCommit({ ...ref, inputTag: "v0.0.21" }, fakeGit())).toThrow(
      "input tag v0.0.21 does not match the workflow ref v0.0.20",
    );
  });

  it("refuses a tag that doesn't exist", () => {
    const git = fakeGit({ "rev-parse --verify --quiet refs/tags/v0.0.20^{commit}": undefined });
    expect(() => gateReleaseCommit(ref, git)).toThrow("tag v0.0.20 does not exist on origin");
  });

  it("refuses a run whose commit isn't the tag's, since provenance would name it", () => {
    expect(() => gateReleaseCommit({ ...ref, eventSha: OLDER }, fakeGit())).toThrow(
      `but this run's commit is ${OLDER}`,
    );
  });

  it("refuses a commit off first-parent main", () => {
    const git = fakeGit({ "rev-list --first-parent origin/main": OLDER });
    expect(() => gateReleaseCommit(ref, git)).toThrow("is not on first-parent main");
  });

  it("refuses a commit when main can't be read", () => {
    const git = fakeGit({ "rev-list --first-parent origin/main": undefined });
    expect(() => gateReleaseCommit(ref, git)).toThrow("is not on first-parent main");
  });

  it.each([
    ["no trailer", ""],
    ["an abbreviated trailer", SOURCE.slice(0, 12)],
    ["an uppercase trailer", SOURCE.toUpperCase()],
    ["a trailer with extra text", `${SOURCE} extra`],
  ])("refuses a commit with %s", (_, trailer) => {
    const git = fakeGit({ [`log -1 --format=%(trailers:key=Source-Commit,valueonly) ${SHA}`]: trailer });
    expect(() => gateReleaseCommit(ref, git)).toThrow("carries no Source-Commit trailer");
  });

  it("accepts a Source-Commit trailer among others", () => {
    const git = fakeGit({ [`log -1 --format=%(trailers:key=Source-Commit,valueonly) ${SHA}`]: `x\n${SOURCE}` });
    expect(gateReleaseCommit(ref, git).sha).toBe(SHA);
  });

  it.each([
    ["another version", JSON.stringify({ version: "0.0.19" }), "declares 0.0.19"],
    ["no version", JSON.stringify({ name: "@morpho-org/viem-dlc" }), "declares undefined"],
    ["no package.json", undefined, "declares undefined"],
  ])("refuses a commit whose package.json declares %s", (_, manifest, message) => {
    expect(() => gateReleaseCommit(ref, fakeGit({ [`show ${SHA}:package.json`]: manifest }))).toThrow(message);
  });
});
