/**
 * solc behind a content-addressed cache. solc is an optional peer dependency: the build uses the one
 * the project installs, and its version is part of the cache key.
 */
import { createHash } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

import type { Abi, Hex } from "viem";

/** The oldest solc the generated code compiles with: the first to know the default EVM version, Cancun. */
export const SOLC_RANGE = "^0.8.24";

/** Bumped when what an entry holds, or what the build checks before caching it, changes. */
const CACHE_FORMAT = 2;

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

export type Compiled = { abi: Abi; bytecode: Hex; deployedBytecode: Hex };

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

/** A cache entry: one contract, and the hash of every file its unit imports. */
type Entry = { imports: Record<string, string>; compiled: Compiled };

const require = createRequire(import.meta.url);
let loaded: Solc | undefined;

const missing = (cause: unknown) =>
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
      throw missing(cause);
    }
  },
  /** The compiler, loaded on the first cache miss. */
  load(): Solc {
    try {
      loaded ??= require("solc");
    } catch (cause) {
      throw missing(cause);
    }
    return loaded!;
  },
};

const hash = (text: string) => createHash("sha256").update(text).digest("hex");

/** Reads a file, or nothing if it can't. */
const read = (file: string) => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
};

/**
 * solc's import callback. A unit solc asks for is an absolute path, or a bare import such as
 * `@scope/pkg/src/I.sol`, which resolves with Node from the files read so far, then, for packages
 * whose `exports` hide their `.sol` files, by walking `node_modules/<package>/<rest>` up from them.
 * `files` maps each unit read to the file it came from.
 */
function importer(roots: readonly string[]) {
  const files: Record<string, string> = {};
  const contents: Record<string, string> = {};
  const resolve = (unit: string) => {
    if (path.isAbsolute(unit)) return unit;
    const [, name, rest] = /^((?:@[^/]+\/)?[^/]+)\/(.+)$/.exec(unit) ?? [];
    for (const from of [...roots, ...Object.values(files)]) {
      try {
        return createRequire(from).resolve(unit);
      } catch {}
      for (let dir = path.dirname(from); name && rest; dir = path.dirname(dir)) {
        const candidate = path.join(dir, "node_modules", name, rest);
        if (fs.existsSync(candidate)) return candidate;
        if (dir === path.dirname(dir)) break;
      }
    }
    return undefined;
  };
  return {
    files,
    contents,
    import(unit: string): { contents: string } | { error: string } {
      const file = resolve(unit);
      const text = file === undefined ? undefined : read(file);
      if (file === undefined || text === undefined) return { error: `cannot read ${unit}` };
      files[unit] = file;
      contents[unit] = text;
      return { contents: text };
    },
  };
}

/**
 * Returns each of `contracts` by `file:name`, compiling `sources` (absolute path to content) as
 * needed. Every contract has its own cache entry, keyed by the compiler, the settings and its unit's
 * source, and valid while every file its unit imports is unchanged. The misses compile together, in
 * one solc pass that reads their imports from disk. On failure, `sources` holds every unit solc saw,
 * so errors can be placed.
 */
export function compile(
  sources: Record<string, string>,
  contracts: readonly { file: string; name: string; root: string }[],
  { cacheDir, evmVersion = "cancun" }: { cacheDir: string; evmVersion?: string | undefined },
): { compiled: Record<string, Compiled> } | { errors: SolcError[]; sources: Record<string, string> } {
  const settings = { ...SETTINGS, evmVersion };
  const entryOf = ({ file, name }: { file: string; name: string }) =>
    path.join(
      cacheDir,
      `${hash(JSON.stringify([CACHE_FORMAT, toolchain.version(), settings, file, name, sources[file]]))}.json`,
    );
  const compiled: Record<string, Compiled> = {};
  const misses = contracts.filter((contract) => {
    try {
      const entry: Entry = JSON.parse(fs.readFileSync(entryOf(contract), "utf8"));
      if (!Object.entries(entry.imports).every(([file, digest]) => hash(read(file) ?? "") === digest)) return true;
      compiled[`${contract.file}:${contract.name}`] = entry.compiled;
      return false;
    } catch {
      return true;
    }
  });
  if (misses.length === 0) return { compiled };

  const solc = toolchain.load();
  // Every unit's AST, to know which files each one imports; each missed contract's code.
  const outputSelection: Record<string, Record<string, string[]>> = { "*": { "": ["ast"] } };
  for (const { file, name } of misses)
    outputSelection[file] = {
      ...outputSelection[file],
      "": ["ast"],
      [name]: [
        "abi",
        "evm.bytecode.object",
        "evm.bytecode.linkReferences",
        "evm.deployedBytecode.object",
        "evm.deployedBytecode.linkReferences",
      ],
    };
  const imported = importer(Object.keys(sources));
  const input = {
    language: "Solidity",
    sources: Object.fromEntries(misses.map(({ file }) => [file, { content: sources[file] }])),
    settings: { ...settings, outputSelection },
  };
  const output: SolcOutput = JSON.parse(solc.compile(JSON.stringify(input), { import: imported.import }));
  const errors = (output.errors ?? []).filter((error) => error.severity === "error");
  // Errors and sources by the files units came from, so a package's file is placed where it is.
  const fileOf = (unit: string) => imported.files[unit] ?? unit;
  if (errors.length > 0)
    return {
      errors: errors.map((error) =>
        error.sourceLocation
          ? { ...error, sourceLocation: { ...error.sourceLocation, file: fileOf(error.sourceLocation.file) } }
          : error,
      ),
      sources: {
        ...sources,
        ...Object.fromEntries(Object.entries(imported.contents).map(([unit, text]) => [fileOf(unit), text])),
      },
    };

  /** Every file `file` imports, directly or not. */
  const importsOf = (file: string, found = new Set<string>()): Set<string> => {
    for (const node of output.sources?.[file]?.ast.nodes ?? [])
      if (node.absolutePath !== undefined && !found.has(node.absolutePath))
        importsOf(node.absolutePath, found.add(node.absolutePath));
    return found;
  };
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
    const entry: Entry = {
      imports: Object.fromEntries(
        [...importsOf(file)].map((unit) => [fileOf(unit), hash(sources[unit] ?? imported.contents[unit] ?? "")]),
      ),
      compiled: {
        abi: found.abi,
        bytecode: `0x${found.evm.bytecode.object}`,
        deployedBytecode: `0x${found.evm.deployedBytecode.object}`,
      },
    };
    compiled[`${file}:${name}`] = entry.compiled;
    // Renamed into place, so a concurrent build never reads half an entry.
    const temporary = `${entryOf(contract)}.${process.pid}.tmp`;
    fs.writeFileSync(temporary, JSON.stringify(entry));
    fs.renameSync(temporary, entryOf(contract));
  }
  return { compiled };
}

/**
 * The structs `file` declares, at file level or in its contracts, by canonical name (`Flow`,
 * `IMarkets.Market`): each member's name and type as solc writes it. Cached like a compiled unit, so
 * a warm build doesn't load the compiler.
 */
export function structsIn(file: string, cacheDir: string): Record<string, [field: string, type: string][]> {
  const content = read(file);
  if (content === undefined) throw new Error(`cannot read ${path.relative(process.cwd(), file)}`);
  const cached = path.join(cacheDir, `${hash(JSON.stringify([toolchain.version(), "structs", file, content]))}.json`);
  try {
    const entry: { imports: Record<string, string>; structs: Record<string, [string, string][]> } = JSON.parse(
      fs.readFileSync(cached, "utf8"),
    );
    if (Object.entries(entry.imports).every(([imported, digest]) => hash(read(imported) ?? "") === digest))
      return entry.structs;
  } catch {}

  const imported = importer([file]);
  const output: SolcOutput = JSON.parse(
    toolchain.load().compile(
      JSON.stringify({
        language: "Solidity",
        sources: { [file]: { content } },
        settings: { outputSelection: { "*": { "": ["ast"] } } },
      }),
      { import: imported.import },
    ),
  );
  const error = (output.errors ?? []).find((error) => error.severity === "error");
  if (error) throw new Error(`${path.relative(process.cwd(), file)}: ${error.message}`);
  const structs: Record<string, [string, string][]> = {};
  const collect = (nodes: readonly AstNode[]) => {
    for (const node of nodes) {
      if (node.nodeType === "ContractDefinition") collect(node.nodes ?? []);
      if (node.nodeType === "StructDefinition")
        structs[node.canonicalName!] = (node.members ?? []).map((member) => [
          member.name,
          member.typeDescriptions.typeString,
        ]);
    }
  };
  collect(output.sources?.[file]?.ast.nodes ?? []);
  const imports = Object.fromEntries(
    Object.entries(imported.contents).map(([unit, contents]) => [imported.files[unit]!, hash(contents)]),
  );
  fs.mkdirSync(cacheDir, { recursive: true });
  const temporary = `${cached}.${process.pid}.tmp`;
  fs.writeFileSync(temporary, JSON.stringify({ imports, structs }));
  fs.renameSync(temporary, cached);
  return structs;
}
