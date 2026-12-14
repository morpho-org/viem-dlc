/**
 * The runtime entry never reaches the build entry or solc, so readers ship without a compiler, and resolves
 * nothing itself: no fs and no import.meta, which a bundle may not support.
 */
import fs from "node:fs";
import path from "node:path";

import { expect, it } from "vitest";

import { REPOSITORY } from "./helpers/author.js";

/** Every module `entry` reaches through static and dynamic imports, and every package it names. */
function reach(entry: string) {
  const modules = new Set<string>();
  const packages = new Set<string>();
  const visit = (file: string) => {
    if (modules.has(file)) return;
    modules.add(file);
    const text = fs.readFileSync(file, "utf8");
    for (const [, specifier] of text.matchAll(/(?:from|import)\s*\(?\s*"([^"]+)"/g)) {
      if (!specifier!.startsWith(".")) packages.add(specifier!);
      else {
        const resolved = path.resolve(path.dirname(file), specifier!);
        visit(fs.existsSync(resolved) ? resolved : resolved.replace(/\.js$/, ".ts"));
      }
    }
  };
  visit(path.join(REPOSITORY, entry));
  return { modules: [...modules].map((file) => path.relative(REPOSITORY, file)), packages: [...packages].sort() };
}

it.each(["src/solidity/index.ts", "dist/solidity/index.js"])("%s imports neither the build, solc nor fs", (entry) => {
  const { modules, packages } = reach(entry);

  expect(modules).toContain(entry.replace("index", "runtime"));
  expect(modules.filter((file) => file.includes("solidity/build"))).toEqual([]);
  expect(packages).not.toContain("solc");
  expect(packages).not.toContain("oxc-parser");
  expect(packages.filter((name) => /^(node:)?(fs|module|path|url)$/.test(name))).toEqual([]);
  for (const file of modules) expect(fs.readFileSync(path.join(REPOSITORY, file), "utf8")).not.toContain("import.meta");
  // Built JavaScript keeps only runtime imports: viem is all the runtime entry needs.
  if (entry.startsWith("dist")) expect(packages).toEqual(["viem", "viem/actions"]);
});

it.each([
  "src/solidity/index.ts",
  "src/solidity/build/index.ts",
  "dist/solidity/index.js",
  "dist/solidity/build/index.js",
])("%s doesn't reach the lint entry", (entry) => {
  expect(reach(entry).modules.filter((file) => file.includes("lint/"))).toEqual([]);
});

it.each(["src/lint/index.ts", "dist/lint/index.js"])("%s imports no package and nothing of the build", (entry) => {
  const { modules, packages } = reach(entry);

  expect(packages).toEqual([]);
  expect(modules.filter((file) => file.includes("solidity/"))).toEqual([]);
});
