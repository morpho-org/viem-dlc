import { builtinModules } from "node:module";
import fs from "node:fs";
import path from "node:path";
import { ResolverFactory } from "oxc-resolver";

import { ExtractError } from "./analyze.mjs";

/**
 * Resolves a slice's imports the way Node would at run time, plus what Node can't: extensionless and `.js`→`.ts`
 * relative imports, directory indexes, and tsconfig `paths` (from each importer's nearest tsconfig).
 * Package `exports` and `#` subpath `imports` follow Node's conditions.
 */
export function createResolver({ conditions = ["node", "import", "default"], within = workspaceRoot(process.cwd()) } = {}) {
  const resolver = new ResolverFactory({
    conditionNames: conditions,
    extensions: [".ts", ".tsx", ".mts", ".js", ".mjs", ".json"],
    extensionAlias: { ".js": [".ts", ".tsx", ".js"], ".mjs": [".mts", ".mjs"] },
    tsconfig: "auto",
    builtinModules: true,
  });
  return (spec, fromFile) => {
    if (spec.startsWith("node:") || builtinModules.includes(spec)) return { kind: "builtin" };
    const result = resolver.resolveFileSync(fromFile, spec);
    if (!result.path) throw new ExtractError(`${fromFile}: cannot resolve '${spec}' (${result.error})`);
    const file = result.path;
    // Sliced: the repository's own source, workspace packages included. Evaluated as is: everything else.
    const local = file.startsWith(within + path.sep) && !file.split(path.sep).includes("node_modules");
    return { kind: local ? "local" : "package", file };
  };
}

/** The nearest directory at or above `dir` with a lockfile or `.git`: what counts as the repository's own source. */
function workspaceRoot(dir) {
  for (let at = path.resolve(dir); ; at = path.dirname(at)) {
    if ([".git", "bun.lock", "pnpm-lock.yaml", "package-lock.json", "yarn.lock"].some((f) => fs.existsSync(path.join(at, f)))) return at;
    if (path.dirname(at) === at) return path.resolve(dir);
  }
}
