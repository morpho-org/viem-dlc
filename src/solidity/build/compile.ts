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
  outputSelection: { "*": { "*": ["abi", "evm.bytecode.object"] } },
};

export type SolcError = { severity: string; type: string; message: string; sourceLocation?: { start: number } };

type Solc = { version(): string; compile(input: string): string };

/** The part of solc's standard JSON output the build reads. */
type SolcOutput = {
  errors?: SolcError[];
  contracts: Record<string, Record<string, { abi: Abi; evm: { bytecode: { object: string } } }>>;
};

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

/** Compiles `source`, one source unit, to its contract named `contract`. */
export function compile(
  contract: string,
  source: string,
  cacheDir: string,
  evmVersion = "cancun",
): { abi: Abi; bytecode: Hex } | { errors: SolcError[] } {
  const settings = { ...SETTINGS, evmVersion };
  const key = createHash("sha256")
    .update(JSON.stringify([solcVersion(), settings, contract, source]))
    .digest("hex");
  const file = path.join(cacheDir, `${key}.json`);
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {}

  solc ??= load();
  const unit = `${contract}.sol`;
  const output: SolcOutput = JSON.parse(
    solc.compile(JSON.stringify({ language: "Solidity", sources: { [unit]: { content: source } }, settings })),
  );
  const errors = (output.errors ?? []).filter((error) => error.severity === "error");
  if (errors.length > 0) return { errors };
  const compiled = output.contracts[unit]?.[contract];
  if (!compiled) throw new Error(`solc compiled no contract ${contract} in ${unit}`);
  const bytecode: Hex = `0x${compiled.evm.bytecode.object}`;
  const artifact = { abi: compiled.abi, bytecode };

  fs.mkdirSync(cacheDir, { recursive: true });
  // Renamed into place, so a concurrent build never reads half an entry.
  const temporary = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(temporary, JSON.stringify(artifact));
  fs.renameSync(temporary, file);
  return artifact;
}
