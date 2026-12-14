import fs from "node:fs";
import path from "node:path";

import type { BuiltContract, ComposableLens, ContractSource } from "../lens.js";
import type { LensArtifact } from "../runtime.js";

import { ExtractError, type Extraction, extract, SOLIDITY } from "./extract.js";
import { evaluate } from "./load.js";
import { type BuildOptions, buildNamespace } from "./namespace.js";

export type { BuildOptions };

export type BuildLensesOptions = BuildOptions & {
  /** Directories, files or globs to scan, relative to the working directory. */
  include: readonly string[];
  /** Where the build writes. */
  outDir: string;
};

/** Directories a scan never enters. */
const SKIP = new Set(["node_modules", "dist", "generated", ".next", ".turbo", ".git", "coverage"]);
const MODULE = /\.(m?[jt]sx?)$/;

/** The modules under `include` that may define lenses: source files that mention the solidity module. */
function scan(include: readonly string[]): string[] {
  const files = new Set<string>();
  const consider = (file: string) => {
    if (MODULE.test(file) && !/\.d\.[mc]?ts$/.test(file) && fs.readFileSync(file, "utf8").includes(SOLIDITY))
      files.add(fs.realpathSync(file));
  };
  const walk = (dir: string) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const file = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        if (!SKIP.has(entry.name)) walk(file);
      } else if (entry.isFile()) consider(file);
    }
  };
  for (const pattern of include) {
    const stat = fs.statSync(pattern, { throwIfNoEntry: false });
    if (stat?.isDirectory()) walk(pattern);
    else if (stat?.isFile()) consider(pattern);
    else {
      const matches = fs
        .globSync(pattern)
        .filter((file) => !file.split(path.sep).some((part) => SKIP.has(part)) && fs.statSync(file).isFile());
      if (matches.length === 0) throw new ExtractError(`include: ${pattern} matches nothing`);
      for (const file of matches) consider(file);
    }
  }
  return [...files].sort();
}

/**
 * Builds the lenses and contracts written inline in the modules `include` names into `outDir`. It finds
 * the modules that import `@morpho-org/viem-dlc/solidity`, and in each its roots: every exported
 * top-level `const` whose value is a `view(…)` chain, or a `.rename()` of a lens, and every exported
 * `contract()`. It evaluates each module sliced down to what its roots read, without the rest, then
 * compiles them: per lens a readable `<name>.sol` and its compiled `<name>.json`, and the registry
 * `lenses.js` and `lenses.d.ts` that holds them all by key, for `withLenses`; per contract, a
 * `<name>.json`, which `index.js` exports with its ABI typed `as const` in `index.d.ts`. It removes the
 * files the last build wrote that this one doesn't. Root names are unique per build.
 *
 * With `check`, it writes nothing to `outDir`: it compares what it would write with what is there,
 * and throws listing the files that are stale, missing or left from a removed lens.
 */
export async function buildLenses({
  include,
  outDir,
  ...options
}: BuildLensesOptions): Promise<Record<string, LensArtifact | BuiltContract>> {
  const extractions: Extraction[] = [];
  const names = new Map<string, string>();
  for (const file of scan(include)) {
    const extraction = extract(file, fs.readFileSync(file, "utf8"));
    if (!extraction || extraction.roots.length === 0) continue;
    for (const { name, line } of extraction.roots) {
      const where = `${path.relative(process.cwd(), file)}:${line}`;
      const known = names.get(name);
      if (known)
        throw new ExtractError(
          `two exports named ${name}, at ${known} and ${where}: a build's lenses and contracts each need their own name`,
        );
      names.set(name, where);
    }
    extractions.push(extraction);
  }
  const namespace = (await evaluate(extractions)) as Record<string, ComposableLens | ContractSource>;
  return buildNamespace(namespace, outDir, options);
}
