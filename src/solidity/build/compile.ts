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
  contracts?: Record<
    string,
    Record<string, { abi: Abi; evm: { bytecode: { object: string }; deployedBytecode: { object: string } } }>
  >;
};

/** A cache entry: the contracts, and the hash of every file solc imported from disk to build them. */
type Entry = { imports: Record<string, string>; compiled: Record<string, Compiled> };

let solc: Solc | undefined;

function load(): Solc {
  let loaded: Solc;
  try {
    loaded = createRequire(import.meta.url)("solc");
  } catch (cause) {
    throw new Error(
      `solc is not installed. It is an optional peer dependency of @morpho-org/viem-dlc, needed only to build lenses: add solc@"${SOLC_RANGE}" as a devDependency.`,
      { cause },
    );
  }
  return loaded;
}

/** The installed solc's version, like `0.8.36+commit.5b8e7ff0.Emscripten.clang`. */
export function solcVersion(): string {
  solc ??= load();
  return solc.version();
}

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
 * Compiles `sources` (absolute path to content) in one solc pass, reading what they import from
 * disk, and returns each of `contracts` by `file:name`. On failure, `sources` holds every unit solc
 * saw, so errors can be placed.
 */
export function compile(
  sources: Record<string, string>,
  contracts: readonly { file: string; name: string }[],
  { cacheDir, evmVersion = "cancun" }: { cacheDir: string; evmVersion?: string | undefined },
): { compiled: Record<string, Compiled> } | { errors: SolcError[]; sources: Record<string, string> } {
  const outputSelection: Record<string, Record<string, string[]>> = {};
  for (const { file, name } of contracts)
    outputSelection[file] = {
      ...outputSelection[file],
      [name]: ["abi", "evm.bytecode.object", "evm.deployedBytecode.object"],
    };
  const settings = { ...SETTINGS, evmVersion, outputSelection };
  const cached = path.join(cacheDir, `${hash(JSON.stringify([solcVersion(), settings, sources]))}.json`);
  try {
    const entry: Entry = JSON.parse(fs.readFileSync(cached, "utf8"));
    if (Object.entries(entry.imports).every(([file, digest]) => hash(read(file) ?? "") === digest))
      return { compiled: entry.compiled };
  } catch {}

  solc ??= load();
  const imported: Record<string, string> = {};
  const input = {
    language: "Solidity",
    sources: Object.fromEntries(Object.entries(sources).map(([file, content]) => [file, { content }])),
    settings,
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

  const compiled: Record<string, Compiled> = {};
  for (const { file, name } of contracts) {
    const found = output.contracts?.[file]?.[name];
    if (!found) throw new Error(`${file} has no contract named ${name}`);
    compiled[`${file}:${name}`] = {
      abi: found.abi,
      bytecode: `0x${found.evm.bytecode.object}`,
      deployedBytecode: `0x${found.evm.deployedBytecode.object}`,
    };
  }

  fs.mkdirSync(cacheDir, { recursive: true });
  // Renamed into place, so a concurrent build never reads half an entry.
  const temporary = `${cached}.${process.pid}.tmp`;
  const imports = Object.fromEntries(Object.entries(imported).map(([file, content]) => [file, hash(content)]));
  fs.writeFileSync(temporary, JSON.stringify({ imports, compiled } satisfies Entry));
  fs.renameSync(temporary, cached);
  return { compiled };
}
