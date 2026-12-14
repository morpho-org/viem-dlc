import fs from "node:fs";
import path from "node:path";

import { buildNamespace } from "../../../dist/solidity/build/namespace.js";
import { isContract, sourceOf } from "../../../dist/solidity/lens.js";
import { ExtractError, SOLIDITY } from "./analyze.mjs";
import { extract } from "./extract.mjs";
import { load } from "./load.mjs";

const SKIP = new Set(["node_modules", "dist", "generated", ".next", ".turbo", ".git"]);

/** Source files under `dirs` that mention the solidity module: the only ones worth parsing. */
export function scan(dirs) {
  const files = [];
  const walk = (dir) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const file = path.join(dir, entry.name);
      if (entry.isDirectory()) { if (!SKIP.has(entry.name)) walk(file); }
      else if (/\.(m?ts|tsx)$/.test(entry.name) && !entry.name.endsWith(".d.ts") && fs.readFileSync(file, "utf8").includes(SOLIDITY)) files.push(file);
    }
  };
  for (const dir of dirs) walk(path.resolve(dir));
  return files;
}

/** Extracts and evaluates the lenses inline in `dirs`, returning them as the namespace the build takes. */
export async function extractLenses(dirs, options) {
  const extraction = extract(scan(dirs), options);
  const namespace = await load(extraction);
  for (const [name, value] of Object.entries(namespace))
    if (!sourceOf(value) && !isContract(value)) throw new ExtractError(`${name} in ${extraction.roots.get(name)} isn't a lens once evaluated`);
  return { namespace, extraction };
}

/** `buildLenses`, for lenses written inline in the files under `dirs`. */
export async function buildInlineLenses(dirs, outDir, options = {}) {
  const { namespace } = await extractLenses(dirs, options);
  return buildNamespace(namespace, outDir, options);
}
