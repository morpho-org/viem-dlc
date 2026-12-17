import { describe, expect, it } from "vitest";

import { chooseDistTag, compareVersions, findDescendantRelease } from "../../../scripts/publish/choose-dist-tag.ts";
import type { Git } from "../../../scripts/publish/workflow.ts";

const RELEASE = "a".repeat(40);
const NEWER = "b".repeat(40);
const SIDE = "c".repeat(40);
const OLDER = "d".repeat(40);

describe("compareVersions", () => {
  it("orders versions numerically, not as text", () => {
    expect(compareVersions([0, 0, 10], [0, 0, 9])).toBeGreaterThan(0);
    expect(compareVersions([0, 1, 0], [0, 0, 99])).toBeGreaterThan(0);
    expect(compareVersions([1, 0, 0], [1, 0, 0])).toBe(0);
    expect(compareVersions([0, 9, 9], [1, 0, 0])).toBeLessThan(0);
  });
});

describe("findDescendantRelease", () => {
  // main: OLDER <- RELEASE <- NEWER; SIDE descends from RELEASE off first-parent main.
  function fakeGit(tags: Readonly<Record<string, string>>, failing?: string): Git {
    const ancestors: Record<string, readonly string[]> = { [NEWER]: [RELEASE, OLDER], [SIDE]: [RELEASE, OLDER] };
    return (args) => {
      const command = args.join(" ");
      if (failing !== undefined && command.startsWith(failing)) return undefined;
      if (command === "rev-list --first-parent origin/main") return [NEWER, RELEASE, OLDER].join("\n");
      if (command === "tag --list v*") return Object.keys(tags).join("\n");
      if (args[0] === "rev-parse") return tags[args[1]!.replace("^{commit}", "")];
      if (args[0] === "merge-base") {
        const [a, b] = [args[1]!, args[2]!];
        if (a === b || ancestors[b]?.includes(a)) return a;
        if (ancestors[a]?.includes(b)) return b;
        return OLDER;
      }
      return undefined;
    };
  }

  it("finds a newer release on first-parent main", () => {
    expect(findDescendantRelease(RELEASE, fakeGit({ "v0.0.19": OLDER, "v0.0.20": RELEASE, "v0.0.21": NEWER }))).toBe(
      "v0.0.21",
    );
  });

  it("ignores the release's own tag and older releases", () => {
    expect(findDescendantRelease(RELEASE, fakeGit({ "v0.0.19": OLDER, "v0.0.20": RELEASE }))).toBeUndefined();
  });

  it("ignores a descendant tag off first-parent main", () => {
    expect(findDescendantRelease(RELEASE, fakeGit({ "v0.0.20": RELEASE, "v9.9.9": SIDE }))).toBeUndefined();
  });

  it("finds nothing in a repository without tags", () => {
    expect(findDescendantRelease(RELEASE, fakeGit({}))).toBeUndefined();
  });

  it("ignores an older release, whose merge base with this one is itself", () => {
    expect(findDescendantRelease(RELEASE, fakeGit({ "v0.0.19": OLDER }))).toBeUndefined();
  });

  it.each([
    ["the tag listing", "tag --list", "could not list the release tags"],
    ["the first-parent history", "rev-list", "could not list first-parent origin/main"],
    ["a listed tag's commit", "rev-parse", "could not resolve v0.0.21"],
    ["the merge base", "merge-base", "could not find the merge base"],
  ])("fails when git can't read %s, instead of finding no newer release", (_, failing, message) => {
    expect(() => findDescendantRelease(RELEASE, fakeGit({ "v0.0.21": NEWER }, failing))).toThrow(message);
  });
});

describe("chooseDistTag", () => {
  const release = { version: "0.0.20", commit: RELEASE, descendant: undefined };

  it("publishes a version newer than npm's latest under latest", () => {
    expect(chooseDistTag({ ...release, currentLatest: () => "0.0.19" })).toEqual({
      distTag: "latest",
      releaseLatest: true,
    });
  });

  it("publishes the first version under latest", () => {
    expect(chooseDistTag({ ...release, currentLatest: () => "" })).toEqual({ distTag: "latest", releaseLatest: true });
  });

  it.each(["0.0.19", "0.0.21", ""])(
    "backfills a release a newer release on main descends from, with npm's latest at %j",
    (latest) => {
      expect(chooseDistTag({ ...release, descendant: "v0.0.21", currentLatest: () => latest })).toMatchObject({
        distTag: "backfill",
        releaseLatest: false,
      });
    },
  );

  it("keeps the Release latest when a newer release on main never reached npm and npm's latest names this version", () => {
    expect(chooseDistTag({ ...release, descendant: "v0.0.21", currentLatest: () => "0.0.20" })).toMatchObject({
      distTag: "backfill",
      releaseLatest: true,
    });
  });

  it("fails when npm's latest can't be read, even with a newer release on main", () => {
    const currentLatest = () => {
      throw new Error("could not read the registry's current latest dist-tag");
    };
    expect(() => chooseDistTag({ ...release, descendant: "v0.0.21", currentLatest })).toThrow("could not read");
  });

  it("keeps the Release latest on a rerun for the version npm's latest names", () => {
    expect(chooseDistTag({ ...release, currentLatest: () => "0.0.20" })).toMatchObject({
      distTag: "backfill",
      releaseLatest: true,
    });
  });

  it("backfills a version older than npm's latest, compared numerically", () => {
    expect(chooseDistTag({ ...release, version: "0.0.9", currentLatest: () => "0.0.10" })).toMatchObject({
      distTag: "backfill",
      releaseLatest: false,
    });
  });

  it.each(["0.0.20-beta.1", "v0.0.20", "0.0", "0.0.20 "])("refuses to publish %j", (version) => {
    expect(() => chooseDistTag({ ...release, version, currentLatest: () => "" })).toThrow(
      "is not a plain x.y.z version",
    );
  });

  it("fails when npm's latest isn't a plain version", () => {
    expect(() => chooseDistTag({ ...release, currentLatest: () => "1.0.0-rc.1" })).toThrow(
      "the registry's latest dist-tag 1.0.0-rc.1 is not a plain x.y.z version",
    );
  });

  it("fails when npm's latest can't be read", () => {
    const currentLatest = () => {
      throw new Error("could not read the registry's current latest dist-tag");
    };
    expect(() => chooseDistTag({ ...release, currentLatest })).toThrow("could not read");
  });
});
