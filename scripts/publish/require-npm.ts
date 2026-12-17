import { runNpm, runStep } from "./workflow.ts";

const MINIMUM = [11, 5, 1] as const;

/**
 * Checks that npm supports trusted publishing (npm 11.5.1 or later). Without it, `npm publish`
 * skips the OIDC exchange and fails, and this job upgrades nothing: an npm install here would run
 * an unpinned, unchecked CLI with the publish token.
 *
 * @param version - Output of `npm --version`, such as `11.19.1`.
 * @throws If the version is malformed or older than 11.5.1.
 */
export function assertTrustedPublishingNpm(version: string): void {
  const match = /^(\d+)\.(\d+)\.(\d+)$/.exec(version.trim());
  if (!match) throw new Error(`unrecognized npm version "${version.trim()}"`);
  const order = Number(match[1]) - MINIMUM[0] || Number(match[2]) - MINIMUM[1] || Number(match[3]) - MINIMUM[2];
  if (order < 0) {
    throw new Error(
      `npm ${version.trim()} predates trusted publishing, which needs 11.5.1; pin a Node version that bundles a newer npm`,
    );
  }
}

if (import.meta.main) {
  runStep(() => {
    const npm = runNpm(["--version"]);
    if (npm.status !== 0) throw new Error("npm --version failed");
    assertTrustedPublishingNpm(npm.stdout);
  });
}
