/**
 * The lint rule, run by the real oxlint binary on the files of ./oxlint, with the plugin loaded from the
 * built package through `jsPlugins` as a consumer loads it. `pnpm test` builds first; run `pnpm build`
 * before running this file on its own.
 *
 * The last test runs the check command on the same files with no lint anywhere: the build refuses every
 * file the rule reports in, on its own.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { beforeAll, describe, expect, it } from "vitest";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const FIXTURES = "test/solidity/oxlint";
const PLUGIN = path.join(ROOT, "dist/solidity/build/adapters/oxlint.js");

interface Reported {
  message: string;
  rule: string;
  severity: string;
  line: number;
  column: number;
}

/** The 1-based line and column of `needle` in a fixture, which is where its diagnostic must point. */
const at = (file: string, needle: string): { line: number; column: number } => {
  const code = fs.readFileSync(path.join(ROOT, FIXTURES, file), "utf8");
  const offset = code.indexOf(needle);
  if (offset < 0 || code.indexOf(needle, offset + 1) >= 0) throw new Error(`${file} must hold "${needle}" once`);
  const before = code.slice(0, offset).split("\n");
  return { line: before.length, column: (before.at(-1) as string).length + 1 };
};

const RULE = "viem-dlc(no-js-call-in-lens)";
const plain = (file: string, callee: string, call: string): Reported => ({
  rule: RULE,
  severity: "error",
  message: `"${callee}" is a plain JavaScript function, which a lens cannot call. Declare it with internal(…), or move its logic into the lens.`,
  ...at(file, call),
});
const unresolved = (file: string, callee: string, call: string, reason: string): Reported => ({
  rule: RULE,
  severity: "error",
  message: `The build cannot tell what "${callee}" is, and refuses this call: ${reason}. A lens calls only what the build reads from source: internal(…) helpers, interface and library functions, and the package's built-ins.`,
  ...at(file, call),
});

describe("no-js-call-in-lens, in oxlint", () => {
  let status: number | null;
  let files = 0;
  const reported = new Map<string, Reported[]>();
  const of = (file: string) => reported.get(file) ?? [];

  beforeAll(() => {
    expect(fs.existsSync(PLUGIN), "the plugin is missing: run pnpm build").toBe(true);
    const run = spawnSync(
      path.join(ROOT, "node_modules/.bin/oxlint"),
      ["-c", path.join(FIXTURES, ".oxlintrc.json"), "-f", "json", FIXTURES],
      { cwd: ROOT, encoding: "utf8" },
    );
    status = run.status;
    const output = JSON.parse(run.stdout) as {
      number_of_files: number;
      diagnostics: {
        message: string;
        code: string;
        severity: string;
        filename: string;
        labels: { span: { line: number; column: number } }[];
      }[];
    };
    files = output.number_of_files;
    for (const diagnostic of output.diagnostics) {
      const [label] = diagnostic.labels;
      if (!label) throw new Error(`a diagnostic has no position: ${diagnostic.message}`);
      const file = path.basename(diagnostic.filename);
      const list = reported.get(file) ?? [];
      list.push({
        rule: diagnostic.code,
        severity: diagnostic.severity,
        message: diagnostic.message,
        line: label.span.line,
        column: label.span.column,
      });
      list.sort((a, b) => a.line - b.line || a.column - b.column);
      reported.set(file, list);
    }
  }, 60_000);

  it("lints every fixture, and fails the run", () => {
    expect(files).toBe(fs.readdirSync(path.join(ROOT, FIXTURES)).filter((file) => file.endsWith(".ts")).length);
    expect(status).toBe(1);
  });

  it("an internal(…) helper imported under another name is not reported", () => {
    expect(of("helper-alias.ts")).toEqual([]);
  });

  it("a plain function of the same signature, imported directly, is reported at the call", () => {
    expect(of("plain-direct.ts")).toEqual([plain("plain-direct.ts", "mulWadPlain", "mulWadPlain(shares, price)")]);
  });

  it("in the method of a lens written with lens({ … }), a plain function is reported at the call", () => {
    expect(of("lens-plain.ts")).toEqual([plain("lens-plain.ts", "mulWadPlain", "mulWadPlain(shares, price)")]);
  });

  it("in the method of a lens written with lens({ … }), an aliased internal(…) helper is not reported", () => {
    expect(of("lens-helper-alias.ts")).toEqual([]);
  });

  it("a call of another lens, of the same module or imported under another name, is not reported", () => {
    expect(of("lens-child.ts")).toEqual([]);
  });

  it("the same function through export { … } from is reported, under the name the lens calls it by", () => {
    expect(of("plain-reexport-named.ts")).toEqual([plain("plain-reexport-named.ts", "scale", "scale(shares, price)")]);
  });

  it("the same function through export * is reported, by name and off a namespace", () => {
    expect(of("plain-reexport-star.ts")).toEqual([
      plain("plain-reexport-star.ts", "mulWadPlain", "mulWadPlain(shares, price)"),
      plain("plain-reexport-star.ts", "math.halfPlain", "math.halfPlain(shares)"),
    ]);
  });

  it("the same function called outside any lens is not reported", () => {
    expect(of("plain-outside.ts")).toEqual([]);
  });

  it("a plain function of the lens's own module is reported: a declaration, and a const holding an arrow", () => {
    expect(of("plain-local.ts")).toEqual([
      plain("plain-local.ts", "double", "double(x)"),
      plain("plain-local.ts", "triple", "triple(x)"),
    ]);
  });

  it("built-ins, interface calls, a library, struct constructors and conversions are not reported", () => {
    expect(of("allowed.ts")).toEqual([]);
  });

  it("a callee the build cannot follow is reported with the build's reason", () => {
    expect(of("unresolved.ts")).toEqual([
      unresolved(
        "unresolved.ts",
        "clamp",
        "clamp(x)",
        `cannot resolve "./missing.js" from ${path.join(ROOT, FIXTURES, "unresolved.ts")}`,
      ),
      unresolved(
        "unresolved.ts",
        "Math.max",
        "Math.max(a, b)",
        '"Math" is not a module-level name. A lens can name its own parameters and locals, and module-level imports, constants, structs, interfaces, immutables, libraries and internal(…) helpers',
      ),
    ]);
  });

  it("nothing else is reported: the helper modules hold no lens", () => {
    expect([...reported.keys()].sort()).toEqual([
      "lens-plain.ts",
      "plain-direct.ts",
      "plain-local.ts",
      "plain-reexport-named.ts",
      "plain-reexport-star.ts",
      "unresolved.ts",
    ]);
  });

  it("with no lint, the build refuses every file the rule reports in, and builds the others", () => {
    const run = spawnSync(
      process.execPath,
      [path.join(ROOT, "dist/solidity/build/adapters/cli.js"), "check", FIXTURES],
      { cwd: ROOT, encoding: "utf8" },
    );
    const refusal = '"mulWadPlain" is a plain function; wrap it in internal(…) to call it from a lens';
    const declared = at("math.ts", "function mulWadPlain");
    expect(run.stderr.trim().split("\n").sort()).toEqual(
      [
        // A function of another module is refused where it is declared, once for each lens that calls it.
        ...["lens-plain.ts", "plain-direct.ts", "plain-reexport-named.ts", "plain-reexport-star.ts"].map(
          () => `${FIXTURES}/math.ts:${declared.line}:${declared.column} - error: ${refusal}`,
        ),
        `${FIXTURES}/plain-local.ts:${at("plain-local.ts", "function double").line}:1 - error: "double" is a plain function; wrap it in internal(…) to call it from a lens`,
        `${FIXTURES}/unresolved.ts:${at("unresolved.ts", "clamp }").line}:${at("unresolved.ts", "clamp }").column} - error: cannot resolve "./missing.js" from ${path.join(ROOT, FIXTURES, "unresolved.ts")}`,
      ].sort(),
    );
    expect(run.stdout).toMatch(/^ok {2}ShareLens {2}test\/solidity\/oxlint\/helper-alias\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/^ok {2}ShareLens {2}test\/solidity\/oxlint\/plain-outside\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/^ok {2}VaultLens {2}test\/solidity\/oxlint\/allowed\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/^ok {2}assetsOf {2}test\/solidity\/oxlint\/lens-helper-alias\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/^ok {2}doubled {2}test\/solidity\/oxlint\/lens-child\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/^ok {2}pricedTwice {2}test\/solidity\/oxlint\/lens-child\.ts {2}\d+ bytes$/m);
    expect(run.stdout).toMatch(/6 lenses compiled, 6 files failed/);
    expect(run.status).toBe(1);
  }, 120_000);
});
