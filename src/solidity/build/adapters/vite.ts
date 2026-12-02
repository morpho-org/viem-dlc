/**
 * `@morpho-org/viem-dlc/solidity/vite`: the plugin for Vitest, Vite, Rolldown and tsdown.
 *
 * ```ts
 * import { solidity } from "@morpho-org/viem-dlc/solidity/vite";
 * export default defineConfig({ plugins: [solidity()] });
 * ```
 *
 * A lens is compiled from every file its names resolve through, and the rewrite removes the imports
 * that tied the lens module to them. So the plugin, not the bundler's module graph, has to make an edit
 * to one of those files reach the lens: each is declared with `addWatchFile`, and the two Vite-side
 * caches that key a transform on the module's own text are handled below.
 *
 * A lens is compiled as its module is loaded, not in a later transform. What a bundler takes for a
 * module's source, and embeds in a source map as `sourcesContent`, is what `load` returned: the
 * rewritten module, which holds no lens body and keeps every line on its line.
 *
 * A module this plugin does not load is one whose source it cannot choose: a module asked for with a
 * query or a fragment, which may ask for something other than the module as written, and a module
 * another plugin loads. A build stops at a lens in such a module, because a map would embed the lens
 * body. A dev server or a test run ships no map, and compiles the lens in its transform.
 */
import { statSync } from "node:fs";
import fs from "node:fs/promises";
import path from "node:path";

import { MENTIONS_PACKAGE } from "../builtins.js";
import { CONFIG_FILE } from "../config.js";
import { diagnosticAt, formatDiagnostic, LensError } from "../errors.js";
import { ImportRefused } from "../import-target.js";
import { transform } from "../transform.js";
import type { TransformOptions } from "../types.js";

/** The part of a Rollup-style plugin context the plugin uses. */
interface PluginContext {
  resolve(source: string, importer?: string): Promise<{ id: string } | null>;
  addWatchFile(file: string): void;
  warn(message: string): void;
  error(error: { message: string; id?: string; loc?: { file?: string; line: number; column: number } }): never;
}

interface ModuleGraph {
  getModulesByFile(file: string): Iterable<unknown> | undefined;
  invalidateModule(module: unknown): void;
}

/** The part of Vite's dev server the plugin uses. */
interface DevServer {
  watcher: {
    on(event: "add" | "change" | "unlink", listener: (file: string) => void): unknown;
    emit(event: "change", file: string): unknown;
  };
  environments?: Record<string, { moduleGraph: ModuleGraph }>;
  moduleGraph?: ModuleGraph;
}

type CacheKeyGenerator = (context: { sourceCode: string }) => string | false | undefined;
/** The part of Vitest's plugin context the plugin uses. */
interface VitestContext {
  defineCacheKeyGenerator?: (generator: CacheKeyGenerator) => void;
  experimental_defineCacheKeyGenerator?: (generator: CacheKeyGenerator) => void;
}

export interface SolidityPlugin {
  name: string;
  enforce: "pre";
  configResolved(config: { command: string }): void;
  load(this: PluginContext, id: string): Promise<{ code: string; map: null } | null>;
  transform(this: PluginContext, code: string, id: string): Promise<{ code: string; map: null } | null>;
  configureServer(server: DevServer): void;
  configureVitest(context: VitestContext): void;
}

const SOURCE_FILE = /\.[cm]?[jt]sx?$/;

const isFile = (file: string): boolean => {
  try {
    return statSync(file, { throwIfNoEntry: false })?.isFile() === true;
  } catch {
    // No path at all: the id of a module another plugin made up.
    return false;
  }
};

/**
 * The file of a module: its id without the query and the fragment it was asked for with, whatever they
 * hold. Everything that asks what kind of file a module is asks about this, never about the id.
 *
 * A query starts at the first `?`. A `#` starts a fragment, unless it is a character of the path, which
 * Vite's resolver allows: so the file is the longest of the id's ends that is a file on disk, and where
 * none is, what comes before the first `#`.
 */
const fileOf = (id: string): string => {
  const [path = id] = id.split("?");
  if (!path.includes("#")) return path;
  const ends = [path, ...[...path.matchAll(/#/g)].map((mark) => path.slice(0, mark.index)).reverse()];
  return ends.find(isFile) ?? (ends.at(-1) as string);
};

const NOT_LOADED =
  "the solidity plugin did not load this module: it was asked for with a query or a fragment, or another plugin loaded it. A source map of the build would then embed the module as it is written, with the body of this lens. Import the module by its path alone, and put solidity() before any plugin that loads source files";

const NOT_A_FILE = (specifier: string) =>
  `"${specifier}" does not name a file alone: it carries a query or a fragment, or a plugin answers it with a module of its own. The application then imports what a loader makes of it, which is not the module a lens would read. A lens reads a module only through an import of its path alone.`;

export function solidity(options: TransformOptions = {}): SolidityPlugin {
  /** A file a lens was compiled from, to the modules holding such a lens. */
  const dependents = new Map<string, Set<string>>();
  /** The modules whose lens did not build when last asked for. */
  const failed = new Set<string>();
  /** True in a dev server and in a test run, which ship no source map. Rolldown and tsdown only build. */
  let serving = false;
  const firstParty = (file: string) => SOURCE_FILE.test(file) && !file.includes("/node_modules/");
  const compile = async (context: PluginContext, code: string, file: string, loaded: boolean) => {
    try {
      const result = await transform(
        code,
        file,
        {
          resolve: async (specifier, importer) => {
            const resolved = await context.resolve(specifier, importer);
            if (!resolved) return undefined;
            // What the application gets for such an import is what a loader makes of it: the text of
            // the file for `?raw`, a module of a plugin's own for an id that is no file.
            if (fileOf(resolved.id) !== resolved.id || !isFile(resolved.id))
              throw new ImportRefused(NOT_A_FILE(specifier));
            return resolved.id;
          },
          addDependency: (dependency) => {
            context.addWatchFile(dependency);
            const lensModules = dependents.get(dependency) ?? new Set<string>();
            dependents.set(dependency, lensModules);
            lensModules.add(file);
          },
          warn: (diagnostic) => context.warn(formatDiagnostic(diagnostic)),
        },
        options,
      );
      if (result && !loaded && !serving)
        throw new LensError(
          result.lenses.map(({ resolved }) =>
            diagnosticAt(result.module, resolved.site.node, NOT_LOADED, resolved.name),
          ),
        );
      failed.delete(file);
      return result ? { code: result.code, map: null } : null;
    } catch (cause) {
      if (!(cause instanceof LensError)) throw cause;
      failed.add(file);
      const [first] = cause.diagnostics;
      return context.error({
        message: cause.message,
        id: first?.file ?? file,
        ...(first ? { loc: { file: first.file, line: first.line, column: first.column - 1 } } : {}),
      });
    }
  };
  return {
    name: "viem-dlc-solidity",
    // Before the host strips types, so the transform sees the module as written and its positions hold.
    enforce: "pre",
    configResolved(config) {
      serving = config.command === "serve";
    },
    async load(id) {
      // A query or a fragment may ask for something other than the module as written: those are left to
      // the loader that answers them, and the transform below sees what it returned.
      if (fileOf(id) !== id || !firstParty(id)) return null;
      const code = await fs.readFile(id, "utf8").catch(() => undefined);
      if (code === undefined) return null;
      const result = await compile(this, code, id, true);
      // The host's own loader, which this one stood in for, is what watches a module's file.
      if (result) this.addWatchFile(id);
      return result;
    },
    // What `load` did not read: a module another plugin loaded, or one asked for with a query or a fragment.
    async transform(code, id) {
      const file = fileOf(id);
      return firstParty(file) ? compile(this, code, file, false) : null;
    },
    // Vite keeps a transform until the module itself changes, so declaring a watched file reruns tests on
    // the old bytecode. A change to a dependency therefore drops the transform of every lens built from it.
    configureServer(server) {
      const graphs = () => [
        ...Object.values(server.environments ?? {}).map((environment) => environment.moduleGraph),
        ...(server.moduleGraph ? [server.moduleGraph] : []),
      ];
      const invalidate = (file: string) => {
        for (const lensModule of dependents.get(file) ?? []) {
          for (const graph of graphs())
            for (const module of graph.getModulesByFile(lensModule) ?? []) graph.invalidateModule(module);
          // A module that failed to build is tied to nothing it read. The edit that can repair it is passed
          // on as a change to the module itself, which is what the server and Vitest's watch mode follow.
          if (failed.delete(lensModule)) server.watcher.emit("change", lensModule);
        }
      };
      server.watcher.on("change", invalidate);
      server.watcher.on("unlink", invalidate);
      // A configuration file that appears is the nearest one for every lens under its directory, and no
      // lens was compiled from a file that did not exist: each such lens module is passed on as changed.
      server.watcher.on("add", (file) => {
        if (path.basename(file) !== CONFIG_FILE) return;
        const directory = path.dirname(file) + path.sep;
        const lensModules = new Set([...failed, ...[...dependents.values()].flatMap((modules) => [...modules])]);
        for (const lensModule of lensModules)
          if (lensModule.startsWith(directory)) server.watcher.emit("change", lensModule);
      });
    },
    // Vitest's file-system module cache keys a transform on the module's own text, which is not all a lens
    // is compiled from. Modules that mention the package are kept out of it; compiled bytecode still comes
    // from the compile cache, which is keyed on the Solidity.
    configureVitest(context) {
      const define = context.defineCacheKeyGenerator ?? context.experimental_defineCacheKeyGenerator;
      define?.(({ sourceCode }) => (MENTIONS_PACKAGE.test(sourceCode) ? false : undefined));
    },
  };
}

export default solidity;
