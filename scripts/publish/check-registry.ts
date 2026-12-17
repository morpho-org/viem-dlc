import { readFileSync } from "node:fs";

import { requireEnv, runNpm, runStep, setOutputs } from "./workflow.ts";

/** How `npm view <name>@<version> version` ended. */
export interface NpmViewResult {
  readonly status: number | null;
  readonly stdout: string;
  readonly stderr: string;
}

/**
 * Says whether npm already has the version. Published versions are immutable, so a published one
 * means a rerun. A registry failure fails closed rather than reading as "unpublished".
 *
 * @throws If the registry's answer is neither the version nor a not-found.
 */
export function isPublished(view: NpmViewResult, version: string): boolean {
  if (view.status === 0) {
    const published = view.stdout.trim();
    if (published === version) return true;
    if (published === "") return false;
    throw new Error("unexpected registry response while checking the version");
  }
  // Registry stderr is third-party text and this log is public: branch on it, never print it.
  if (view.stderr.includes("E404")) return false;
  throw new Error("unexpected npm registry failure while checking the version; rerun after checking registry status");
}

if (import.meta.main) {
  runStep(() => {
    const version = requireEnv("VERSION");
    const { name } = JSON.parse(readFileSync("package.json", "utf8")) as { name: string };
    const published = isPublished(runNpm(["view", `${name}@${version}`, "version"]), version);
    if (published) console.log(`::notice::${name}@${version} is already published`);
    setOutputs(requireEnv("GITHUB_OUTPUT"), { exists: String(published) });
  });
}
