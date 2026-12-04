/**
 * A clean author checkout type-checks with stock TypeScript before anything is built: `#lenses`
 * resolves to the source factories under the `lens-source` condition.
 */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { expect, it } from "vitest";

import { cleanCopy, REPOSITORY, TSC } from "./helpers/author.js";

it("infers inputs, outputs and batches, and refuses mistakes, before the build", () => {
  const author = cleanCopy(fs.mkdtempSync(path.join(os.tmpdir(), "lens-types-")));
  fs.mkdirSync(path.join(author, "node_modules/@morpho-org"), { recursive: true });
  fs.symlinkSync(REPOSITORY, path.join(author, "node_modules/@morpho-org/viem-dlc"));
  fs.symlinkSync(path.join(REPOSITORY, "node_modules/viem"), path.join(author, "node_modules/viem"));

  expect(fs.existsSync(path.join(author, "generated"))).toBe(false);
  execFileSync(TSC, ["--project", author, "--noEmit"], { encoding: "utf8" });
  expect(fs.existsSync(path.join(author, "generated"))).toBe(false);
}, 60_000);
