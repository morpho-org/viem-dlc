/**
 * The editor's types, as a consumer gets them: a project outside this repository that installs the
 * packed package, viem and TypeScript, and runs `tsc --noEmit` with no plugin and no generated file.
 * Runs the built package: `pnpm test` builds first.
 *
 * The file compiled is `../types/lens.ts`, which `pnpm typecheck` also compiles against the source.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { installPackage, ROOT } from "./helpers/project.js";

const TYPE_TESTS = fs.readFileSync(path.join(import.meta.dirname, "../types/lens.ts"), "utf8");

describe("lens({ … }) in a clean consumer project, under stock tsc", { timeout: 120_000 }, () => {
  let dir: string;
  beforeAll(() => {
    // Outside the repository, so nothing is found by walking up: no tsconfig, no paths, no node_modules.
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "viem-dlc-consumer-types-"));
    installPackage(dir);
    for (const name of ["viem", "typescript"])
      fs.symlinkSync(fs.realpathSync(path.join(ROOT, "node_modules", name)), path.join(dir, "node_modules", name));
    fs.writeFileSync(path.join(dir, "package.json"), '{ "name": "consumer", "private": true, "type": "module" }\n');
    fs.writeFileSync(
      path.join(dir, "tsconfig.json"),
      `${JSON.stringify(
        {
          compilerOptions: {
            target: "ES2022",
            module: "ESNext",
            moduleResolution: "Bundler",
            strict: true,
            noEmit: true,
            skipLibCheck: true,
            types: [],
          },
          include: ["src"],
        },
        null,
        2,
      )}\n`,
    );
  });
  afterAll(() => fs.rmSync(dir, { recursive: true, force: true }));

  const typecheck = (source: string) => {
    fs.rmSync(path.join(dir, "src"), { recursive: true, force: true });
    fs.mkdirSync(path.join(dir, "src"));
    fs.writeFileSync(path.join(dir, "src/lens.ts"), source);
    const tsc = spawnSync(process.execPath, ["node_modules/typescript/bin/tsc", "--noEmit", "--pretty", "false"], {
      cwd: dir,
      encoding: "utf8",
    });
    return { ok: tsc.status === 0, output: `${tsc.stdout}${tsc.stderr}` };
  };

  /** Replaces the one occurrence of `from`, and gives the 1-based line it is on. */
  const mutate = (source: string, from: string, to: string) => {
    expect(source.split(from), from).toHaveLength(2);
    return { source: source.replace(from, to), line: source.slice(0, source.indexOf(from)).split("\n").length };
  };

  it("resolves the package from its packed files, and accepts every assertion of the type tests", () => {
    expect(fs.realpathSync(path.join(dir, "node_modules/@morpho-org/viem-dlc"))).not.toContain(ROOT);
    const run = typecheck(TYPE_TESTS);
    expect(run.output).toBe("");
    expect(run.ok).toBe(true);
  });

  // The assertions are exact: each one below is changed to what a looser design would give, and tsc
  // then refuses the file at that line and at no other.
  it.each([
    {
      design: "one that widens every integer to bigint",
      from: 'Equal<ContractFunctionReturnType<Stepped, "view", "next">, number>',
      to: 'Equal<ContractFunctionReturnType<Stepped, "view", "next">, bigint>',
    },
    {
      design: "one that widens a uint8 argument to bigint",
      from: 'Equal<ContractFunctionArgs<Stepped, "view", "next">, readonly [number]>',
      to: 'Equal<ContractFunctionArgs<Stepped, "view", "next">, readonly [bigint]>',
    },
    {
      design: "one whose result is unknown",
      from: "Equal<Awaited<typeof doubledResult>, bigint>",
      to: "Equal<Awaited<typeof doubledResult>, unknown>",
    },
    {
      design: "one whose result is any",
      from: "Equal<Awaited<typeof doubledResult>, bigint>",
      to: "Equal<Awaited<typeof doubledResult>, any>",
    },
    {
      design: "one whose struct fields are all bigint",
      from: "Equal<Awaited<typeof quotedResult>, { decimals: number; price: bigint; feed: Address }>",
      to: "Equal<Awaited<typeof quotedResult>, { decimals: bigint; price: bigint; feed: Address }>",
    },
    {
      design: "one whose batch results are unknown",
      from: "Equal<Awaited<typeof shares>, { results: bigint[]; skipped: number[] }>",
      to: "Equal<Awaited<typeof shares>, { results: unknown[]; skipped: number[] }>",
    },
    {
      design: "one whose batch results are the struct with a field a number",
      from: "Equal<Awaited<typeof positions>, { results: { shares: bigint; assets: bigint }[]; skipped: number[] }>",
      to: "Equal<Awaited<typeof positions>, { results: { shares: number; assets: bigint }[]; skipped: number[] }>",
    },
    {
      design: "one whose each takes any element",
      from: "Equal<Parameters<typeof sharesOf.each>[1], readonly Address[]>",
      to: "Equal<Parameters<typeof sharesOf.each>[1], readonly unknown[]>",
    },
    {
      design: "one that gives each to a method of two parameters",
      from: "Equal<typeof quoted.each, never>",
      to: "Equal<typeof quoted.each, unknown>",
    },
    {
      design: "one that accepts any function name",
      from: 'Equal<ContractFunctionName<Doubled, "view">, "double">',
      to: 'Equal<ContractFunctionName<Doubled, "view">, string>',
    },
  ])("an assertion written for $design is refused, at its line", ({ from, to }) => {
    const { source, line } = mutate(TYPE_TESTS, from, to);
    const run = typecheck(source);
    expect(run.ok, run.output).toBe(false);
    const errors = run.output.split("\n").filter((text) => text.includes("error TS"));
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatch(new RegExp(`^src/lens\\.ts\\(${line},\\d+\\): error TS2344: `));
  });

  // Each refusal is real: with what is refused put right, the ts-expect-error above it has no error to expect.
  it.each([
    { refusal: "a function name the lens does not have", from: 'functionName: "triple"', to: 'functionName: "double"' },
    {
      refusal: "a contract whose ABI lacks a function of the interface, given to with",
      from: "sharesOf.with({ vault: { address: VAULT, abi: erc20 } });",
      to: "sharesOf.with({ vault: { address: VAULT, abi: erc4626 } });",
    },
    {
      refusal: "such a contract, given to each",
      from: "getContract({ address: VAULT, abi: erc20, client })",
      to: "getContract({ address: VAULT, abi: erc4626, client })",
    },
    {
      refusal: "a capture the lens does not list",
      from: "sharesOf.with({ vault: VAULT, other: VAULT });",
      to: "sharesOf.with({ vault: VAULT });",
    },
    { refusal: "each without its captures", from: "sharesOf.each(client, owners);", to: "stepped.each(client, [1]);" },
  ])("the ts-expect-error over $refusal has no error once it is put right", ({ from, to }) => {
    const { source, line } = mutate(TYPE_TESTS, from, to);
    const run = typecheck(source);
    expect(run.ok, run.output).toBe(false);
    expect(run.output).toMatch(new RegExp(`^src/lens\\.ts\\(${line - 1},\\d+\\): error TS2578: `, "m"));
  });
});
