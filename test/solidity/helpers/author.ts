import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const REPOSITORY = fileURLToPath(new URL("../../..", import.meta.url));
export const FIXTURE = path.join(REPOSITORY, "test/solidity/fixtures/author");
export const TSC = path.join(REPOSITORY, "node_modules/.bin/tsc");

/** Copies the author fixture into `into`, without anything a build or an install leaves. */
export function cleanCopy(into: string): string {
  fs.cpSync(FIXTURE, into, {
    recursive: true,
    filter: (source) => !/[/\\](generated|dist|node_modules)$/.test(source),
  });
  return into;
}
