/**
 * The orchestrator, and the whole API an adapter needs.
 *
 * ```ts
 * const result = await transform(code, id, { resolve, addDependency });
 * if (result) return result.code;
 * ```
 *
 * For one module it finds the lenses, and takes each through resolve, print and compile, then rewrites
 * the module. Every file it reads is reported to the host as it is read, so a build that then fails
 * has still told the host which files can repair it.
 *
 * The host's resolver finds the file an import names, and every answer is checked before a module is
 * read through it: see `import-target.ts`. An import that may name another file under other conditions
 * stops the build at the import, in every host alike. A host's resolver can refuse an import the same
 * way, by throwing {@link ImportRefused}. It returns null for a module with no lens, after
 * one test of its text and no parse when the module cannot name the package. Every failure is a
 * {@link LensError} whose diagnostics carry a TypeScript file, line and column.
 *
 * Nothing here evaluates anything or imports an application module.
 */
import fs from "node:fs";

import type { Span } from "oxc-parser";

import { compile, SolcUnavailableError } from "./compile.js";
import { ConfigError, findConfigFile, readConfig } from "./config.js";
import { diagnosticAt, LensError } from "./errors.js";
import { find, mentionsPackage } from "./find.js";
import { checkImport, ImportRefused } from "./import-target.js";
import { parseModule } from "./module.js";
import { printSolidity } from "./print-solidity.js";
import { resolve } from "./resolve.js";
import { rewrite } from "./rewrite.js";
import { mapSolcDiagnostics } from "./solc-errors.js";
import type {
  BuiltLens,
  BuiltModule,
  ModuleLoader,
  SourceModule,
  SyncTransformHost,
  TransformHost,
  TransformOptions,
  TransformResult,
} from "./types.js";

/** Raised inside a stage when the host's asynchronous resolver has not been asked about an import yet. */
class PendingResolution extends Error {
  readonly specifier: string;
  readonly importer: string;

  constructor(specifier: string, importer: string) {
    super(`unresolved import "${specifier}" from ${importer}`);
    this.specifier = specifier;
    this.importer = importer;
  }
}

/** solc's warning that a function's state mutability can be restricted to pure. */
const RESTRICT_TO_PURE = "2018";

type Resolver = (specifier: string, importer: string) => string | undefined;

/** Reports each file a build of the module `id` reads to the host, once, the moment it is read. */
const reporter = (id: string, host: TransformHost): ((file: string) => void) => {
  const reported = new Set([id]);
  return (file) => {
    if (reported.has(file)) return;
    reported.add(file);
    host.addDependency(file);
  };
};

/** Where a module names an import: the specifier of its first import or re-export of it. */
const specifierNode = (module: SourceModule, specifier: string): Span => {
  for (const statement of module.program.body) {
    const { source } = statement as { source?: (Span & { value: string }) | null };
    if (source?.value === specifier) return source;
  }
  /* v8 ignore next -- @preserve: a stage asks only about a specifier it read in this module */
  return module.program;
};

/**
 * How the stages reach other files: the host's resolver, with every answer checked before a module is
 * read through it, and one parse of each file. The build and the lint rule read modules through the same one.
 */
export const moduleLoader = (options: {
  resolveImport: Resolver;
  readFile(file: string): string;
  /** Every module parsed so far, by file. A stage asks about the imports of a module it has loaded. */
  parsed: Map<string, SourceModule>;
  /** Called with a file the moment it is read. */
  onLoad(file: string): void;
  /** Called with each manifest an import was decided by. */
  onManifest(file: string): void;
  /** The lens being built, for an error at an import. */
  lens(): string | undefined;
}): ModuleLoader => {
  const { resolveImport, readFile, parsed, onLoad, onManifest, lens } = options;
  return {
    resolve(specifier, importer) {
      try {
        const file = resolveImport(specifier, importer);
        if (file !== undefined) checkImport(specifier, importer, file, onManifest);
        return file;
      } catch (cause) {
        if (!(cause instanceof ImportRefused)) throw cause;
        const importing = parsed.get(importer) as SourceModule;
        throw new LensError([diagnosticAt(importing, specifierNode(importing, specifier), cause.message, lens())]);
      }
    },
    load(file) {
      let module = parsed.get(file);
      if (!module) {
        onLoad(file);
        module = parseModule(file, readFile(file));
        parsed.set(file, module);
      }
      return module;
    },
  };
};

const buildOnce = (
  code: string,
  id: string,
  resolveImport: Resolver,
  host: Pick<TransformHost, "readFile" | "warn">,
  options: TransformOptions,
  parsed: Map<string, SourceModule>,
  report: (file: string) => void,
): BuiltModule | null => {
  if (!mentionsPackage(code)) return null;
  const readFile = host.readFile ?? ((file: string) => fs.readFileSync(file, "utf8"));
  const dependencies = new Set<string>();
  /** The lens being built, for an error at an import. */
  let lens: string | undefined;
  const loader = moduleLoader({
    resolveImport,
    readFile,
    parsed,
    onLoad: report,
    onManifest(manifest) {
      report(manifest);
      dependencies.add(manifest);
    },
    lens: () => lens,
  });
  let module = parsed.get(id);
  if (!module || module.code !== code) {
    module = parseModule(id, code);
    parsed.set(id, module);
  }
  const sites = find(module);
  const [firstSite] = sites;
  if (!firstSite) return null;

  const lenses: BuiltLens[] = [];
  for (const site of sites) {
    lens = site.name;
    const resolved = resolve(site, module, loader);
    for (const file of resolved.files) if (file !== id) dependencies.add(file);
    const printed = printSolidity(resolved);
    const refuse = (message: string): never => {
      throw new LensError([diagnosticAt(module, site.node, message, site.name)]);
    };
    let config = options.config;
    try {
      // The file is a dependency before it is known to hold a configuration: an edit is what repairs it.
      const configFile = config?.path ?? findConfigFile(id);
      report(configFile);
      config ??= readConfig(configFile);
    } catch (cause) {
      if (cause instanceof ConfigError) refuse(cause.message);
      throw cause;
    }
    dependencies.add(config.path);
    let result: ReturnType<typeof compile>;
    try {
      result = compile({ contractName: resolved.name, solidity: printed.solidity }, config, { cache: options.cache });
    } catch (cause) {
      if (cause instanceof SolcUnavailableError) refuse(`the lens ${site.name} needs compiling: ${cause.message}`);
      if (cause instanceof ConfigError) refuse(cause.message);
      throw cause;
    }
    // The method of lens({ … }) is view, and has no way to say pure: solc's advice to restrict it to pure
    // asks for what cannot be written there, so it is not passed on.
    const warnings = site.method
      ? result.warnings.filter((warning) => warning.errorCode !== RESTRICT_TO_PURE)
      : result.warnings;
    for (const warning of mapSolcDiagnostics(warnings, printed, resolved)) host.warn?.(warning);
    if (!result.ok) throw new LensError(mapSolcDiagnostics(result.errors, printed, resolved));
    lenses.push({ resolved, printed, artifact: result.artifact });
  }
  return { module, lenses, dependencies: [...dependencies] };
};

/**
 * A module's lenses, compiled, without the rewrite: what the check command and the tests read.
 * Null when the module has no lens. The host is told of each file as it is read, as in {@link transform}.
 */
export async function build(
  code: string,
  id: string,
  host: TransformHost,
  options: TransformOptions = {},
): Promise<BuiltModule | null> {
  // The stages are synchronous and the host's resolver may not be. An import the host has not been asked
  // about raises PendingResolution; it is awaited and the build runs again, reusing every parse.
  const answers = new Map<string, () => string | undefined>();
  const parsed = new Map<string, SourceModule>();
  const report = reporter(id, host);
  const lookup: Resolver = (specifier, importer) => {
    const answer = answers.get(`${importer}\0${specifier}`);
    if (!answer) throw new PendingResolution(specifier, importer);
    return answer();
  };
  for (;;) {
    try {
      return buildOnce(code, id, lookup, host, options, parsed, report);
    } catch (cause) {
      if (!(cause instanceof PendingResolution)) throw cause;
      const { specifier, importer } = cause;
      // What the host answers, or throws, is given each time the stage asks again.
      answers.set(
        `${importer}\0${specifier}`,
        await Promise.resolve()
          .then(() => host.resolve(specifier, importer))
          .then(
            (file) => () => file,
            (refusal: unknown) => () => {
              throw refusal;
            },
          ),
      );
    }
  }
}

/** {@link build} for a host whose resolver is synchronous. */
export function buildSync(
  code: string,
  id: string,
  host: SyncTransformHost,
  options: TransformOptions = {},
): BuiltModule | null {
  const resolveImport: Resolver = (specifier, importer) => host.resolve(specifier, importer);
  return buildOnce(code, id, resolveImport, host, options, new Map(), reporter(id, host));
}

const finish = (built: BuiltModule | null): TransformResult | null =>
  built && { ...built, code: rewrite(built.module, built.lenses) };

/**
 * Transforms one module. `id` is the module's absolute path, without a query. Returns null when the
 * module has no lens, and the host then keeps the module as it is.
 */
export async function transform(
  code: string,
  id: string,
  host: TransformHost,
  options: TransformOptions = {},
): Promise<TransformResult | null> {
  return finish(await build(code, id, host, options));
}

/** {@link transform} for a host whose resolver is synchronous, such as a Node `load` hook. */
export function transformSync(
  code: string,
  id: string,
  host: SyncTransformHost,
  options: TransformOptions = {},
): TransformResult | null {
  return finish(buildSync(code, id, host, options));
}
