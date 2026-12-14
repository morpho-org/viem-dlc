import module from "node:module";
import path from "node:path";
import { pathToFileURL } from "node:url";
import vm from "node:vm";

import { isContract, sourceOf } from "../lens.js";

import { ExtractError, type Extraction } from "./extract.js";

const DEPENDENCY_HINT =
  "lens dependencies must be importable by Node: add the .ts extension, or move it to a module without app imports";
const IMPORT_ERRORS = new Set([
  "ERR_MODULE_NOT_FOUND",
  "ERR_PACKAGE_PATH_NOT_EXPORTED",
  "ERR_UNSUPPORTED_DIR_IMPORT",
  "ERR_UNKNOWN_FILE_EXTENSION",
  "ERR_UNSUPPORTED_TYPESCRIPT_SYNTAX",
  "ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING",
]);

const viaFunction = new Function("url", "return import(url)") as (url: string) => Promise<Record<string, unknown>>;
const viaScript = (url: string) =>
  new vm.Script(`import(${JSON.stringify(url)})`, {
    importModuleDynamically: vm.constants.USE_MAIN_CONTEXT_DEFAULT_LOADER,
  }).runInThisContext() as Promise<Record<string, unknown>>;

/**
 * Node's own `import()`, which the load hook applies to. Where a test runner's module loader evaluates
 * this module, a `Function`'s `import()` has no loader, and a script's on Node's main loader does.
 */
async function nativeImport(url: string): Promise<Record<string, unknown>> {
  try {
    return await viaFunction(url);
  } catch (error) {
    if ((error as { code?: string }).code !== "ERR_VM_DYNAMIC_IMPORT_CALLBACK_MISSING") throw error;
    return viaScript(url);
  }
}

let builds = 0;

/**
 * Evaluates each slice in this process, under its module's own URL plus a query, so it never shares a
 * module record with the module itself while `import.meta`, relative `contract()` paths and the stacks the
 * build maps solc errors with stay the module's. Returns the roots' values by name.
 */
export async function evaluate(extractions: readonly Extraction[]): Promise<Record<string, unknown>> {
  if (typeof module.registerHooks !== "function")
    throw new Error("building lenses needs module.registerHooks and type stripping: Node 22.18 or later");
  const query = `?lens-slice=${++builds}`;
  const slices = new Map(
    extractions.map((extraction) => [`${pathToFileURL(extraction.file).href}${query}`, extraction]),
  );
  const hooks = module.registerHooks({
    load(url, context, nextLoad) {
      const extraction = slices.get(url);
      if (!extraction) return nextLoad(url, context);
      const format = /\.[mc]?tsx?$/.test(extraction.file) ? "module-typescript" : "module";
      return { format, source: extraction.slice, shortCircuit: true };
    },
  });
  try {
    const namespace: Record<string, unknown> = {};
    for (const [url, { file, roots }] of slices) {
      let exports: Record<string, unknown>;
      try {
        exports = await nativeImport(url);
      } catch (cause) {
        const { code, message } = cause as { code?: string; message?: string };
        const relative = path.relative(process.cwd(), file);
        throw new ExtractError(
          IMPORT_ERRORS.has(code ?? "")
            ? `${relative}: ${message}\n  ${DEPENDENCY_HINT}`
            : `${relative}: evaluating its lenses threw: ${message}\n  what a lens imports runs whole in Node, and ${DEPENDENCY_HINT}`,
          { cause },
        );
      }
      for (const root of roots) {
        const value = exports[root.name];
        const where = `${path.relative(process.cwd(), file)}:${root.line}`;
        if (root.kind === "contract" && !isContract(value))
          throw new ExtractError(`${where}: ${root.name} isn't a contract() once evaluated`);
        if (root.kind === "view" && !sourceOf(value))
          throw new ExtractError(`${where}: ${root.name} isn't a lens once evaluated`);
        if (root.kind === "renamed" && !sourceOf(value)) continue;
        namespace[root.name] = value;
      }
    }
    return namespace;
  } finally {
    hooks.deregister();
  }
}
