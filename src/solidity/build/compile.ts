/**
 * solc behind a content-addressed cache. solc is an optional peer dependency: the build uses the one
 * the project installs, and its version is part of the cache key.
 */
import { createHash } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

import type { Abi } from "viem";

import type { BuiltContract, StructField } from "../lens.js";

/** The oldest solc the generated code compiles with: the first to know the default EVM version, Cancun. */
export const SOLC_RANGE = "^0.8.24";

/** Bumped when what an entry holds, or what the build checks before caching it, changes. */
const CACHE_FORMAT = 5;

const SETTINGS = {
  optimizer: { enabled: true, runs: 200 },
  metadata: { bytecodeHash: "none", appendCBOR: false },
};

export type SolcError = {
  severity: string;
  type: string;
  message: string;
  sourceLocation?: { file: string; start: number };
};

type Solc = {
  version(): string;
  compile(input: string, callbacks: { import(file: string): { contents: string } | { error: string } }): string;
};

/** The part of a solc AST node the build reads. */
type AstNode = {
  nodeType: string;
  absolutePath?: string;
  canonicalName?: string;
  nodes?: AstNode[];
  members?: { name: string; typeDescriptions: { typeString: string } }[];
};

/** Code as solc emits it: hex, with the libraries it would need linked, by file and name. */
type Bytecode = { object: string; linkReferences?: Record<string, Record<string, unknown>> };

/** The part of solc's standard JSON output the build reads. */
type SolcOutput = {
  errors?: SolcError[];
  sources?: Record<string, { ast: { nodes: AstNode[] } }>;
  contracts?: Record<string, Record<string, { abi: Abi; evm: { bytecode: Bytecode; deployedBytecode: Bytecode } }>>;
};

type CacheEntry = { importsFootprint: string; compiled: BuiltContract };

const require = createRequire(import.meta.url);
let loaded: Solc | undefined;

const solcMissingError = (cause: unknown) =>
  new Error(
    `solc is not installed. It is an optional peer dependency of @morpho-org/viem-dlc, needed only to build lenses: add solc@"${SOLC_RANGE}" as a devDependency.`,
    { cause },
  );

/** The project's solc. Its methods are looked up on each call, so a test can spy on them. */
export const toolchain = {
  /** The installed solc's version, from its package.json: reading it doesn't load the compiler. */
  version(): string {
    try {
      return (JSON.parse(fs.readFileSync(require.resolve("solc/package.json"), "utf8")) as { version: string }).version;
    } catch (cause) {
      throw solcMissingError(cause);
    }
  },
  /** The compiler, loaded on the first cache miss. */
  loadOnce(): Solc {
    try {
      loaded ??= require("solc");
    } catch (cause) {
      throw solcMissingError(cause);
    }
    return loaded!;
  },
};

const hash = (text: string) => createHash("sha256").update(text).digest("hex");

const tryRead = (file: string) => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
};

function stripComments(source: string): string {
  let out = "";
  for (let i = 0; i < source.length; ) {
    const c = source[i]!;
    if (c === '"' || c === "'") {
      let j = i + 1;
      while (j < source.length && source[j] !== c) j += source[j] === "\\" ? 2 : 1;
      out += source.slice(i, j + 1);
      i = j + 1;
    } else if (source.startsWith("//", i)) {
      const end = source.indexOf("\n", i);
      i = end < 0 ? source.length : end;
    } else if (source.startsWith("/*", i)) {
      const end = source.indexOf("*/", i + 2);
      i = end < 0 ? source.length : end + 2;
      out += " ";
    } else {
      out += c;
      i++;
    }
  }
  return out;
}

/**
 * Where a bare import such as `@scope/pkg/src/I.sol` lands from `importer`: the first
 * `node_modules/@scope/pkg/src/I.sol` up from it, as Node finds packages, whatever their `exports` say.
 * Resolved afresh each time, so a switched symlink is seen, which Node's own resolver caches.
 */
export function resolveImport(importer: string, spec: string): string | undefined {
  for (let dir = path.dirname(importer); ; dir = path.dirname(dir)) {
    const candidate = path.join(dir, "node_modules", spec);
    if (fs.existsSync(candidate)) return fs.realpathSync(candidate);
    if (dir === path.dirname(dir)) return undefined;
  }
}

/** How each bare import resolved: from the importing file, the spec, to the file. */
export type Edge = [importer: string, spec: string, file: string];

/**
 * The files `roots` (absolute path to content) import, directly or not, read from their import
 * directives, each bare import resolved from the file that imports it.
 */
export function importGraph(roots: Record<string, string>): { files: Record<string, string>; edges: Edge[] } {
  const files: Record<string, string> = {};
  const edges: Edge[] = [];
  const queue = Object.keys(roots);
  for (let file = queue.shift(); file !== undefined; file = queue.shift()) {
    if (file in files) continue;
    const source = roots[file] ?? tryRead(file);
    if (source === undefined) continue;
    files[file] = source;
    for (const [, spec] of stripComments(source).matchAll(/\bimport\s+[^;"']*?["']([^"']+)["'][^;]*;/g)) {
      const relative = spec!.startsWith("./") || spec!.startsWith("../");
      const imported =
        relative || path.isAbsolute(spec!) ? path.resolve(path.dirname(file), spec!) : resolveImport(file, spec!);
      if (imported === undefined) continue;
      if (!relative && !path.isAbsolute(spec!)) edges.push([file, spec!, imported]);
      queue.push(imported);
    }
  }
  return { files, edges };
}

/** solc context remappings that land every bare import where `importGraph` resolved it. */
const remappings = (edges: readonly Edge[]) => edges.map(([importer, spec, file]) => `${importer}:${spec}=${file}`);

/** solc's import callback: with the remappings, every unit is an absolute path. */
const importCallback = (files: Record<string, string>) => ({
  import(unit: string): { contents: string } | { error: string } {
    const contents = files[unit] ?? tryRead(unit);
    return contents === undefined ? { error: `cannot read ${unit}` } : { contents };
  },
});

/** How `root`'s imports resolved and what they hold, to tell when a cached unit's imports change. */
const footprint = ({ files, edges }: { files: Record<string, string>; edges: Edge[] }, root: string) =>
  hash(
    JSON.stringify([
      edges,
      Object.entries(files).flatMap(([file, text]) => (file === root ? [] : [[file, hash(text)]])),
    ]),
  );

/**
 * Returns each of `targets` by `file:name`, compiling `sources` (absolute path to content) as
 * needed. Every contract has its own cache entry, keyed by the compiler, the settings and its unit's
 * source, and valid while its unit's imports resolve to the same files, unchanged. The misses compile
 * together, in one solc pass that reads their imports from disk. On failure, `sources` holds every
 * unit solc saw, so errors can be placed.
 */
export function compile(
  sources: Record<string, string>,
  targets: readonly { file: string; name: string; root: string }[],
  { cacheDir, evmVersion = "cancun" }: { cacheDir: string; evmVersion?: string | undefined },
): { compiled: Record<string, BuiltContract> } | { errors: SolcError[]; sources: Record<string, string> } {
  const settings = { ...SETTINGS, evmVersion };
  const cacheFileOf = ({ file, name }: { file: string; name: string }) =>
    path.join(
      cacheDir,
      `${hash(JSON.stringify([CACHE_FORMAT, toolchain.version(), settings, file, name, sources[file]]))}.json`,
    );
  const graphs = new Map<string, ReturnType<typeof importGraph>>();
  const graphOf = (file: string) => {
    if (!graphs.has(file)) graphs.set(file, importGraph({ [file]: sources[file]! }));
    return graphs.get(file)!;
  };
  const compiled: Record<string, BuiltContract> = {};
  const misses = targets.filter((contract) => {
    try {
      const entry: CacheEntry = JSON.parse(fs.readFileSync(cacheFileOf(contract), "utf8"));
      if (entry.importsFootprint !== footprint(graphOf(contract.file), contract.file)) return true;
      compiled[`${contract.file}:${contract.name}`] = entry.compiled;
      return false;
    } catch {
      return true;
    }
  });
  if (misses.length === 0) return { compiled };

  const solc = toolchain.loadOnce();
  const files = Object.assign({}, ...misses.map(({ file }) => graphOf(file).files));
  const outputSelection: Record<string, Record<string, string[]>> = {};
  for (const { file, name } of misses)
    outputSelection[file] = {
      ...outputSelection[file],
      [name]: [
        "abi",
        "evm.bytecode.object",
        "evm.bytecode.linkReferences",
        "evm.deployedBytecode.object",
        "evm.deployedBytecode.linkReferences",
      ],
    };
  const input = {
    language: "Solidity",
    sources: Object.fromEntries(misses.map(({ file }) => [file, { content: sources[file] }])),
    settings: {
      ...settings,
      outputSelection,
      remappings: [...new Set(remappings(misses.flatMap(({ file }) => graphOf(file).edges)))],
    },
  };
  const output: SolcOutput = JSON.parse(solc.compile(JSON.stringify(input), importCallback(files)));
  const errors = (output.errors ?? []).filter((error) => error.severity === "error");
  if (errors.length > 0) return { errors, sources: { ...sources, ...files } };

  // Nothing is linked: code that calls a library's public functions is refused before it is cached.
  for (const { file, name, root } of misses) {
    const found = output.contracts?.[file]?.[name];
    if (!found) throw new Error(`${file} has no contract named ${name}`);
    const [library] = [found.evm.bytecode, found.evm.deployedBytecode].flatMap((code) =>
      Object.values(code.linkReferences ?? {}).flatMap(Object.keys),
    );
    if (library !== undefined)
      throw new Error(
        `${root}: its bytecode calls library ${library}, which buildLenses doesn't link; make the library's functions internal`,
      );
  }
  fs.mkdirSync(cacheDir, { recursive: true });
  for (const contract of misses) {
    const { file, name } = contract;
    const found = output.contracts![file]![name]!;
    const entry: CacheEntry = {
      importsFootprint: footprint(graphOf(file), file),
      compiled: {
        abi: found.abi,
        bytecode: `0x${found.evm.bytecode.object}`,
        deployedBytecode: `0x${found.evm.deployedBytecode.object}`,
      },
    };
    compiled[`${file}:${name}`] = entry.compiled;
    // Renamed into place, so a concurrent build never reads half an entry.
    const temporary = `${cacheFileOf(contract)}.${process.pid}.tmp`;
    fs.writeFileSync(temporary, JSON.stringify(entry));
    fs.renameSync(temporary, cacheFileOf(contract));
  }
  return { compiled };
}

/**
 * The structs `file` declares, at file level or in its contracts, by canonical name (`Flow`,
 * `IMarkets.Market`): each member's type, as solc writes it, and name. Cached like a compiled unit, so
 * a warm build doesn't load the compiler.
 */
export function structsIn(file: string, cacheDir: string): Record<string, StructField[]> {
  const content = tryRead(file);
  if (content === undefined) throw new Error(`cannot read ${path.relative(process.cwd(), file)}`);
  const cacheFile = path.join(
    cacheDir,
    `${hash(JSON.stringify([CACHE_FORMAT, toolchain.version(), "structs", file, content]))}.json`,
  );
  const graph = importGraph({ [file]: content });
  try {
    const entry: { importsFootprint: string; structs: Record<string, StructField[]> } = JSON.parse(
      fs.readFileSync(cacheFile, "utf8"),
    );
    if (entry.importsFootprint === footprint(graph, file)) return entry.structs;
  } catch {}

  const output: SolcOutput = JSON.parse(
    toolchain.loadOnce().compile(
      JSON.stringify({
        language: "Solidity",
        sources: { [file]: { content } },
        settings: { outputSelection: { "*": { "": ["ast"] } }, remappings: remappings(graph.edges) },
      }),
      importCallback(graph.files),
    ),
  );
  const error = (output.errors ?? []).find((error) => error.severity === "error");
  if (error) throw new Error(`${path.relative(process.cwd(), file)}: ${error.message}`);
  const structs: Record<string, StructField[]> = {};
  const collect = (nodes: readonly AstNode[]) => {
    for (const node of nodes) {
      if (node.nodeType === "ContractDefinition") collect(node.nodes ?? []);
      if (node.nodeType === "StructDefinition")
        structs[node.canonicalName!] = (node.members ?? []).map((member) => [
          member.typeDescriptions.typeString,
          member.name,
        ]);
    }
  };
  collect(output.sources?.[file]?.ast.nodes ?? []);
  fs.mkdirSync(cacheDir, { recursive: true });
  const temporary = `${cacheFile}.${process.pid}.tmp`;
  fs.writeFileSync(temporary, JSON.stringify({ importsFootprint: footprint(graph, file), structs }));
  fs.renameSync(temporary, cacheFile);
  return structs;
}
