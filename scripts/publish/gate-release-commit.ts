import { type Git, git, requireEnv, runStep, setOutputs } from "./workflow.ts";

/** What the run was started on. */
export interface ReleaseRef {
  /** `github.ref_type`: `tag` for a release. */
  readonly refType: string;
  /** `github.ref_name`: the release tag, such as `v0.0.20`. */
  readonly refName: string;
  /** The `tag` input of a manual run, which only confirms the ref; empty on a tag push. */
  readonly inputTag: string;
  /** `github.sha`: the commit npm's provenance attestation will name. */
  readonly eventSha: string;
}

/** A commit proven to be a release of this repository. */
export interface ReleaseCommit {
  readonly sha: string;
  readonly tag: string;
  readonly version: string;
}

const SOURCE_COMMIT = /^[0-9a-f]{40}$/;

function readVersion(manifest: string | undefined): string | undefined {
  if (manifest === undefined) return undefined;
  const { version } = JSON.parse(manifest) as { version?: unknown };
  return typeof version === "string" ? version : undefined;
}

/**
 * Proves that the run's ref is a `v*` release tag naming a release commit: one on first-parent
 * `origin/main` that carries the sync's `Source-Commit:` trailer and whose `package.json` declares
 * the tag's version. The tag must also name the run's own commit, since provenance names that one.
 *
 * @throws With the reason the commit isn't published.
 */
export function gateReleaseCommit(ref: ReleaseRef, git: Git): ReleaseCommit {
  const tag = ref.refName;
  if (ref.refType !== "tag" || !tag.startsWith("v")) {
    throw new Error(`${ref.refType} ${tag} is not a v* release tag; select the release tag as the workflow ref`);
  }
  if (ref.inputTag !== "" && ref.inputTag !== tag) {
    throw new Error(
      `input tag ${ref.inputTag} does not match the workflow ref ${tag}; select the release tag as the workflow ref`,
    );
  }
  const sha = git(["rev-parse", "--verify", "--quiet", `refs/tags/${tag}^{commit}`]);
  if (sha === undefined) throw new Error(`tag ${tag} does not exist on origin`);
  if (sha !== ref.eventSha) {
    throw new Error(
      `${tag} points at ${sha}, but this run's commit is ${ref.eventSha}, which provenance would name; dispatch this workflow on the release tag's ref`,
    );
  }
  const firstParentMain = git(["rev-list", "--first-parent", "origin/main"])?.split("\n") ?? [];
  if (!firstParentMain.includes(sha)) {
    throw new Error(`${tag} points at ${sha}, which is not on first-parent main; refusing to publish it`);
  }
  const trailers = git(["log", "-1", "--format=%(trailers:key=Source-Commit,valueonly)", sha]) ?? "";
  if (!trailers.split("\n").some((line) => SOURCE_COMMIT.test(line))) {
    throw new Error(
      `${tag} points at ${sha}, which carries no Source-Commit trailer and so is not a release commit; refusing to publish it`,
    );
  }
  const version = readVersion(git(["show", `${sha}:package.json`]));
  if (version === undefined || `v${version}` !== tag) {
    throw new Error(`${tag} points at ${sha}, whose package.json declares ${version}; refusing to publish it`);
  }
  return { sha, tag, version };
}

if (import.meta.main) {
  runStep(() => {
    const release = gateReleaseCommit(
      {
        refType: requireEnv("REF_TYPE"),
        refName: requireEnv("REF_NAME"),
        inputTag: process.env.TAG ?? "",
        eventSha: requireEnv("GITHUB_SHA"),
      },
      git,
    );
    console.log(`publishing release ${release.tag}`);
    setOutputs(requireEnv("GITHUB_OUTPUT"), { ...release });
  });
}
