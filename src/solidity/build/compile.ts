/**
 * solc behind a content-addressed cache. solc is an optional peer dependency, loaded on a cache miss
 * only, so a warm cache needs no compiler.
 */
import { createHash } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";

import type { Abi, Hex } from "viem";

export const SOLC_VERSION = "0.8.36";

const SETTINGS = {
  optimizer: { enabled: true, runs: 200 },
  metadata: { bytecodeHash: "none", appendCBOR: false },
  outputSelection: { "*": { "*": ["abi", "evm.bytecode.object"] } },
};

export type SolcError = { severity: string; type: string; message: string; sourceLocation?: { start: number } };

type Solc = { version(): string; compile(input: string): string };

let solc: Solc | undefined;

function load(): Solc {
  let loaded: Solc;
  try {
    loaded = createRequire(import.meta.url)("solc") as Solc;
  } catch (cause) {
    throw new Error(
      `solc is not installed. It is an optional peer dependency of @morpho-org/viem-dlc, needed only to build lenses: add solc@${SOLC_VERSION} as a devDependency.`,
      { cause },
    );
  }
  if (!loaded.version().startsWith(`${SOLC_VERSION}+`))
    throw new Error(`lenses build with solc ${SOLC_VERSION}, and solc ${loaded.version()} is installed`);
  return loaded;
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
    .update(JSON.stringify([SOLC_VERSION, settings, contract, source]))
    .digest("hex");
  const file = path.join(cacheDir, `${key}.json`);
  try {
    return JSON.parse(fs.readFileSync(file, "utf8"));
  } catch {}

  solc ??= load();
  const unit = `${contract}.sol`;
  const output = JSON.parse(
    solc.compile(JSON.stringify({ language: "Solidity", sources: { [unit]: { content: source } }, settings })),
  );
  const errors = ((output.errors ?? []) as SolcError[]).filter((error) => error.severity === "error");
  if (errors.length > 0) return { errors };
  const { abi, evm } = output.contracts[unit][contract];
  const artifact = { abi, bytecode: `0x${evm.bytecode.object}` as Hex };

  fs.mkdirSync(cacheDir, { recursive: true });
  // Renamed into place, so a concurrent build never reads half an entry.
  const temporary = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(temporary, JSON.stringify(artifact));
  fs.renameSync(temporary, file);
  return artifact;
}
