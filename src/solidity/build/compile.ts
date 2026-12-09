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

/** The part of solc's standard JSON output the build reads. */
type SolcOutput = {
  errors?: SolcError[];
  sources?: Record<string, { ast: { nodes: { absolutePath?: string }[] } }>;
  contracts?: Record<
    string,
    Record<string, { abi: Abi; evm: { bytecode: { object: string }; deployedBytecode: { object: string } } }>
  >;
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

/** Reads a source unit solc imports: units are absolute paths. */
const read = (file: string) => {
  try {
    return fs.readFileSync(file, "utf8");
  } catch {
    return undefined;
  }
};

/**
 * Returns each of `contracts` by `file:name`, compiling `sources` (absolute path to content) as
 * needed. Every contract has its own cache entry, keyed by the compiler, the settings and its unit's
 * source, and valid while every file its unit imports is unchanged. The misses compile together, in
 * one solc pass that reads their imports from disk. On failure, `sources` holds every unit solc saw,
 * so errors can be placed.
 */
export function compile(
  sources: Record<string, string>,
  contracts: readonly { file: string; name: string }[],
  { cacheDir, evmVersion = "cancun" }: { cacheDir: string; evmVersion?: string | undefined },
): { compiled: Record<string, Compiled> } | { errors: SolcError[]; sources: Record<string, string> } {
  const settings = { ...SETTINGS, evmVersion };
  const entryOf = ({ file, name }: { file: string; name: string }) =>
    path.join(cacheDir, `${hash(JSON.stringify([toolchain.version(), settings, file, name, sources[file]]))}.json`);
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
      [name]: ["abi", "evm.bytecode.object", "evm.deployedBytecode.object"],
    };
  const imported: Record<string, string> = {};
  const input = {
    language: "Solidity",
    sources: Object.fromEntries(misses.map(({ file }) => [file, { content: sources[file] }])),
    settings: { ...settings, outputSelection },
  };
  const output: SolcOutput = JSON.parse(
    solc.compile(JSON.stringify(input), {
      import(file) {
        const contents = read(file);
        if (contents === undefined) return { error: `cannot read ${file}` };
        imported[file] = contents;
        return { contents };
      },
    }),
  );
  const errors = (output.errors ?? []).filter((error) => error.severity === "error");
  if (errors.length > 0) return { errors, sources: { ...sources, ...imported } };

  /** Every file `file` imports, directly or not. */
  const importsOf = (file: string, found = new Set<string>()): Set<string> => {
    for (const node of output.sources?.[file]?.ast.nodes ?? [])
      if (node.absolutePath !== undefined && !found.has(node.absolutePath))
        importsOf(node.absolutePath, found.add(node.absolutePath));
    return found;
  };
  fs.mkdirSync(cacheDir, { recursive: true });
  for (const contract of misses) {
    const { file, name } = contract;
    const found = output.contracts?.[file]?.[name];
    if (!found) throw new Error(`${file} has no contract named ${name}`);
    const entry: Entry = {
      imports: Object.fromEntries(
        [...importsOf(file)].map((imported) => [imported, hash(sources[imported] ?? read(imported) ?? "")]),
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
