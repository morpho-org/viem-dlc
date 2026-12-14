import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const REPOSITORY = fileURLToPath(new URL("../../..", import.meta.url));
export const TSC = path.join(REPOSITORY, "node_modules/.bin/tsc");

/** Copies the author fixture into `into` as a clean checkout: without anything a build or an install leaves. */
export function copyAuthorFixture(into: string): string {
  fs.cpSync(path.join(REPOSITORY, "test/solidity/fixtures/author"), into, {
    recursive: true,
    filter: (source) => !/[/\\](dist|node_modules|generated)$/.test(source),
  });
  return into;
}
