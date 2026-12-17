/**
 * Distribution: a clean copy of the author package type-checks with nothing built, then builds its
 * lenses and an npm tarball, and an isolated consumer without solc type-checks and calls them through
 * the registry the package ships.
 */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { pad, toHex } from "viem";
import { expect, it } from "vitest";

import { runNpm } from "../../scripts/publish/workflow.ts";

import { requireAnvil, startAnvil } from "./helpers/anvil.js";
import { copyAuthorFixture, REPOSITORY, TSC } from "./helpers/author.js";

const run = (command: string, args: readonly string[], cwd: string) =>
  execFileSync(command, args, { cwd, encoding: "utf8", stdio: "pipe", env: { ...process.env, NODE_OPTIONS: "" } });

/**
 * Packs `directory` and returns the tarball's path. npm runs as the release scripts run it, single-threaded
 * and time-limited: its `process.exit()` can otherwise deadlock on Node 24 and 26 (nodejs/node#64274).
 */
const pack = (directory: string, into: string) => {
  const npm = runNpm(["pack", "--ignore-scripts", "--json", "--pack-destination", into], {
    cwd: directory,
    env: { ...process.env, NODE_OPTIONS: "" },
  });
  if (npm.status !== 0) throw new Error(`npm pack failed (${npm.signal ?? npm.status}): ${npm.stderr}`);
  return path.join(into, JSON.parse(npm.stdout)[0].filename);
};

const install = (project: string, name: string, tarball: string) => {
  const target = path.join(project, "node_modules", name);
  fs.mkdirSync(target, { recursive: true });
  run("tar", ["-xzf", tarball, "--strip-components=1", "-C", target], project);
};

const link = (project: string, ...names: string[]) => {
  for (const name of names) {
    const target = path.join(project, "node_modules", name);
    fs.mkdirSync(path.dirname(target), { recursive: true });
    fs.symlinkSync(fs.realpathSync(path.join(REPOSITORY, "node_modules", name)), target);
  }
};

const CONSUMER = `import { createPublicClient, defineChain, http, type Address, type Hex } from "viem";
import { foundry } from "viem/chains";
import { chainConfig, ethereumFacts } from "@morpho-org/viem-dlc/chains";
import { withLenses } from "@morpho-org/viem-dlc/solidity";
import { deployless } from "@morpho-org/viem-dlc/transports";
import { balancesOf, doubleShares, marketOf, positionOf, splitOf } from "lens-author";
import { MockVault } from "lens-author/contracts";
import { lenses } from "lens-author/lenses";

type Equal<a, b> = (<t>() => t extends a ? 1 : 2) extends <t>() => t extends b ? 1 : 2 ? true : false;
type Expect<_ extends true> = true;

const [url, vault, owner] = process.argv.slice(2) as [string, Address, Address];
const chain = defineChain({ ...foundry, ...chainConfig }).extend({ viemDlc: ethereumFacts });
const plain = createPublicClient({ chain, transport: deployless(http(url)) });
const client = plain.extend(withLenses(lenses));

const one = await positionOf(client, { args: [owner], contracts: { vault } });
const { results, skipped } = await positionOf(client, { args: [owner, owner], contracts: { vault } });

type _args = Expect<Equal<Parameters<typeof positionOf>[1]["args"], readonly Address[]>>;
type _contracts = Expect<Equal<Parameters<typeof positionOf>[1]["contracts"], { vault: Address }>>;
type _merged = Expect<Equal<Parameters<typeof splitOf>[1]["contracts"], { source: Address; vault: Address }>>;
type _results = Expect<Equal<typeof results, { shares: bigint; assets: bigint }[]>>;
type _abi = Expect<Equal<Extract<(typeof MockVault)["abi"][number], { name: "adapters" }>["outputs"], readonly [{ readonly name: ""; readonly type: "address[]"; readonly internalType: "address[]" }]>>;
type _declared = Expect<Equal<Awaited<ReturnType<typeof marketOf>>["results"], { id: Hex; params: readonly { loan: Address; lltv: bigint }[]; last: { from: Address; amount: bigint } }[]>>;
type _key = Expect<Equal<Parameters<typeof balancesOf>[1]["args"], readonly { id: Hex; user: Address }[]>>;
type _nested = Expect<
  Equal<Awaited<ReturnType<typeof balancesOf>>["results"], { total: bigint; legs: readonly { token: Address; amount: bigint }[] }[]>
>;
// @ts-expect-error the packaged lens is typed: Position has no such field
void one.results[0]?.balance;
export function mistakes() {
// @ts-expect-error positionOf has no slot named source
positionOf(client, { args: [owner], contracts: { vault, source: vault } });
// @ts-expect-error splitOf needs its source slot
splitOf(client, { args: [owner], contracts: { vault } });
// @ts-expect-error the items are addresses
positionOf(client, { args: [1n], contracts: { vault } });
// @ts-expect-error the client needs the package's lenses
positionOf(plain, { args: [owner], contracts: { vault } });
}
const [position] = one.results;
const doubled = await doubleShares(client, vault, [owner]);
console.log(JSON.stringify({ shares: String(position?.shares), assets: String(position?.assets), batch: results.length, skipped, doubled: String(doubled.get(owner)) }));
`;

it("type-checks a clean author checkout before any build, and packs readers that run without its sources or solc", async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "lens-distribution-"));
  const libraryTarball = pack(REPOSITORY, root);

  const author = copyAuthorFixture(path.join(root, "author"));
  install(author, "@morpho-org/viem-dlc", libraryTarball);
  link(author, "viem", "valibot", "solc", "oxc-parser");
  // Stock TS7 checks src/checks.ts against the lenses' sources, with nothing generated.
  expect(fs.existsSync(path.join(author, "generated"))).toBe(false);
  run(TSC, ["--project", author], author);
  run(process.execPath, ["build.ts"], author);
  // The line where positionOf's template opens.
  const lines = fs.readFileSync(path.join(author, "src/vaults.ts"), "utf8").split("\n");
  const start = lines.findIndex((text) => text.includes('view("positionOf'));
  const line = lines.findIndex((text, i) => i >= start && text.endsWith("`")) + 1;
  expect(fs.readFileSync(path.join(author, "generated/positionOf.sol"), "utf8")).toMatch(
    new RegExp(`// positionOf\\(address owner\\) returns \\(Position\\) at \\.\\./src/vaults\\.ts:${line}:\\d+\\n`),
  );
  const authorTarball = pack(author, root);

  const consumer = path.join(root, "consumer");
  fs.mkdirSync(consumer);
  fs.writeFileSync(path.join(consumer, "package.json"), JSON.stringify({ type: "module" }));
  fs.writeFileSync(
    path.join(consumer, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: { module: "NodeNext", target: "ES2022", strict: true, noEmit: true, types: ["node"] },
    }),
  );
  fs.writeFileSync(path.join(consumer, "index.ts"), CONSUMER);
  install(consumer, "lens-author", authorTarball);
  install(consumer, "@morpho-org/viem-dlc", libraryTarball);
  link(consumer, "viem", "valibot", "@types/node");
  expect(fs.readdirSync(path.join(consumer, "node_modules/lens-author")).sort()).toEqual([
    "dist",
    "generated",
    "package.json",
  ]);
  expect(() => run(process.execPath, ["--input-type=module", "-e", "await import('solc')"], consumer)).toThrow();
  run(TSC, ["--project", consumer], consumer);

  if (!requireAnvil()) return;
  const anvil = await startAnvil(JSON.parse(fs.readFileSync(path.join(author, "generated/MockVault.json"), "utf8")));
  try {
    const vault = await anvil.deployVault(4n);
    const owner = pad(toHex(7), { size: 20 });
    await anvil.writeVault(vault, "setBalances", [[owner], [3n]]);
    const output = run(process.execPath, ["index.ts", anvil.url, vault, owner], consumer);
    expect(JSON.parse(output)).toEqual({ shares: "3", assets: "12", batch: 2, skipped: [], doubled: "6" });
  } finally {
    anvil.stop();
  }
}, 120_000);
