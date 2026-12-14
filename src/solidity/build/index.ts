import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import type { BuiltContract } from "../lens.js";
import type { LensArtifact } from "../runtime.js";

import { type BuildOptions, buildNamespace } from "./namespace.js";

export type { BuildOptions };

/**
 * Builds the lenses module at `module` (a `URL` or a path) into `outDir`. It imports the module:
 * every export must be a lens or a `contract()` value, defined there or re-exported from other files,
 * and each is a root. Per lens it writes a readable `<name>.sol` and its compiled `<name>.json`, and
 * the registry `lenses.js` and `lenses.d.ts` holds them all by key, for `withLenses`; per contract, a
 * `<name>.json`, which `index.js` exports with its ABI typed `as const` in `index.d.ts`. It removes the
 * files the last build wrote that this one doesn't.
 *
 * With `check`, it writes nothing to `outDir`: it compares what it would write with what is there,
 * and throws listing the files that are stale, missing or left from a removed lens.
 */
export async function buildLenses(
  module: URL | string,
  outDir: string,
  options: BuildOptions = {},
): Promise<Record<string, LensArtifact | BuiltContract>> {
  const file = module instanceof URL ? fileURLToPath(module) : path.resolve(module);
  return buildNamespace(await import(pathToFileURL(file).href), outDir, options);
}
