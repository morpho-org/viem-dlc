import { readFileSync } from "node:fs";

import { type Git, git, requireEnv, runNpm, runStep, setOutputs } from "./workflow.ts";

/** The npm dist-tag a publish uses, and whether the GitHub Release is marked latest. */
export interface DistTagDecision {
  readonly distTag: "latest" | "backfill";
  readonly releaseLatest: boolean;
  readonly notice?: string;
}

const PLAIN_VERSION = /^(\d+)\.(\d+)\.(\d+)$/;

function parse(version: string): readonly [number, number, number] | undefined {
  const match = PLAIN_VERSION.exec(version);
  return match ? [Number(match[1]), Number(match[2]), Number(match[3])] : undefined;
}

/**
 * Compares two plain `x.y.z` versions numerically.
 *
 * @returns A negative number, zero or a positive number as `a` is older than, equal to or newer than `b`.
 */
export function compareVersions(a: readonly [number, number, number], b: readonly [number, number, number]): number {
  return a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
}

/**
 * Finds a `v*` release tag on first-parent `origin/main` whose commit descends from `commit`,
 * which makes `commit` an older release. A git command that fails throws rather than reading as
 * "no newer release", which would let an older release publish under `latest`.
 *
 * @returns The first such tag, or `undefined`.
 * @throws If git can't list first-parent `origin/main` or the tags, resolve a listed tag, or find
 *   the merge base of `commit` and a tag's commit.
 */
export function findDescendantRelease(commit: string, git: Git): string | undefined {
  const read = (args: readonly string[], what: string): string => {
    const output = git(args);
    if (output === undefined) throw new Error(`could not ${what}; rerun after checking the checkout`);
    return output;
  };
  const firstParentMain = new Set(
    read(["rev-list", "--first-parent", "origin/main"], "list first-parent origin/main").split("\n"),
  );
  const tags = read(["tag", "--list", "v*"], "list the release tags").split("\n");
  return tags.find((tag) => {
    if (tag === "") return false;
    const tagCommit = read(["rev-parse", `${tag}^{commit}`], `resolve ${tag}`);
    if (tagCommit === commit || !firstParentMain.has(tagCommit)) return false;
    // `commit` is an ancestor of the tag's commit exactly when it is their merge base. Both sit on
    // first-parent main, so they always have one, and a failure is an error, never "not an ancestor".
    return read(["merge-base", commit, tagCommit], `find the merge base of ${commit} and ${tag}`) === commit;
  });
}

/**
 * Chooses the dist-tag so that npm's `latest` only moves forward. A release older than a newer
 * release on main, or than npm's current `latest`, publishes under `backfill`. The GitHub Release
 * is marked latest when the version is or becomes npm's `latest`, even when a newer release on
 * main never reached npm: a rerun for the version `latest` already names publishes nothing, so its
 * dist-tag doesn't apply.
 *
 * @param release.descendant - A newer release descending from this one, from {@link findDescendantRelease}.
 * @param release.currentLatest - Reads npm's current `latest`, empty when there is none.
 * @throws If the version isn't a plain `x.y.z`, or npm's `latest` can't be read or compared.
 */
export function chooseDistTag(release: {
  readonly version: string;
  readonly commit: string;
  readonly descendant: string | undefined;
  readonly currentLatest: () => string;
}): DistTagDecision {
  const version = parse(release.version);
  if (version === undefined) {
    throw new Error(`${release.version} is not a plain x.y.z version; this workflow publishes stable releases only`);
  }
  const current = release.currentLatest();
  if (release.descendant !== undefined) {
    const releaseLatest = current === release.version;
    return {
      distTag: "backfill",
      releaseLatest,
      notice: `release ${release.descendant} descends from ${release.commit}; publishing under the backfill dist-tag${
        releaseLatest ? `, and keeping the GitHub Release latest because npm's latest is still ${release.version}` : ""
      }`,
    };
  }
  if (current === release.version) {
    return {
      distTag: "backfill",
      releaseLatest: true,
      notice: `${release.version} is already the current latest; a publish would use the backfill dist-tag`,
    };
  }
  if (current === "") return { distTag: "latest", releaseLatest: true };
  const latest = parse(current);
  if (latest === undefined) throw new Error(`the registry's latest dist-tag ${current} is not a plain x.y.z version`);
  if (compareVersions(latest, version) > 0) {
    return {
      distTag: "backfill",
      releaseLatest: false,
      notice: `${release.version} does not advance the current latest ${current}; publishing under the backfill dist-tag`,
    };
  }
  return { distTag: "latest", releaseLatest: true };
}

if (import.meta.main) {
  runStep(() => {
    const commit = git(["rev-parse", "HEAD"]);
    if (commit === undefined) throw new Error("could not read the checked-out commit");
    const { name } = JSON.parse(readFileSync("package.json", "utf8")) as { name: string };
    const decision = chooseDistTag({
      version: requireEnv("VERSION"),
      commit,
      descendant: findDescendantRelease(commit, git),
      currentLatest: () => {
        const view = runNpm(["view", name, "dist-tags.latest"]);
        if (view.status !== 0) {
          throw new Error(
            "could not read the registry's current latest dist-tag; rerun after checking registry status",
          );
        }
        return view.stdout.trim();
      },
    });
    if (decision.notice !== undefined) console.log(`::notice::${decision.notice}`);
    setOutputs(requireEnv("GITHUB_OUTPUT"), {
      dist_tag: decision.distTag,
      release_latest: String(decision.releaseLatest),
    });
  });
}
