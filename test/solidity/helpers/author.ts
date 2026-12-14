import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const REPOSITORY = fileURLToPath(new URL("../../..", import.meta.url));
export const TSC = path.join(REPOSITORY, "node_modules/.bin/tsc");
export const AUTHOR = path.join(REPOSITORY, "test/solidity/fixtures/author");
/** The fixture's modules that define lenses and contracts, as a build includes them. */
export const AUTHOR_LENS_MODULES = ["markets", "vaults", "portfolio"].map((name) =>
  path.relative(process.cwd(), path.join(AUTHOR, "src", `${name}.ts`)),
);

/**
 * Links the fixture's `@morpho-org/viem-dlc` to this repository, as installing it would, so that Node
 * resolves it from the fixture's modules when a build evaluates their lenses. Needs `dist` built.
 */
export function linkAuthorRuntime(): void {
  const link = path.join(AUTHOR, "node_modules/@morpho-org/viem-dlc");
  if (fs.existsSync(link)) return;
  fs.mkdirSync(path.dirname(link), { recursive: true });
  fs.symlinkSync(REPOSITORY, link, "dir");
}

/** Copies the author fixture into `into` as a clean checkout: without anything a build or an install leaves. */
export function copyAuthorFixture(into: string): string {
  fs.cpSync(AUTHOR, into, {
    recursive: true,
    filter: (source) => !/[/\\](dist|node_modules|generated)$/.test(source),
  });
  return into;
}
