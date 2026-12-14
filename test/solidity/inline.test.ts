/**
 * Lenses written inline in ordinary modules: what the build extracts from a module it slices, and what it
 * refuses rather than build silently wrong. Each case is a directory of modules the build includes.
 */
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { createPublicClient, custom, parseAbi } from "viem";
import { describe, expect, it } from "vitest";

import { extract } from "../../src/solidity/build/extract.js";
import { buildLenses } from "../../src/solidity/build/index.js";
import { type LensRegistry, type LensRegistryClient, struct, view, withLenses } from "../../src/solidity/index.js";
import { lensKey, sourceOf } from "../../src/solidity/lens.js";
import { deployless } from "../../src/transports/deployless/index.js";

const ROOT = path.resolve("test/solidity/.generated/inline");
const SOLIDITY = `import { contract, struct, view } from "@morpho-org/viem-dlc/solidity";\n`;
const ABIS = `import { parseAbi } from "viem";
export const vaultAbi = parseAbi(["function balanceOf(address owner) view returns (uint256)"]);
`;
const VAULT_ABI = parseAbi(["function balanceOf(address owner) view returns (uint256)"]);

/** Writes `files` into a fresh directory named for the case, and returns it. */
function write(name: string, files: Record<string, string>): string {
  const dir = path.join(ROOT, name.replace(/\W+/g, "-"));
  fs.rmSync(dir, { recursive: true, force: true });
  for (const [file, text] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
    fs.writeFileSync(path.join(dir, file), text);
  }
  return dir;
}

/** Builds the case's modules, and returns what the build wrote. */
async function build(name: string, files: Record<string, string>) {
  const dir = write(name, files);
  const outDir = `${dir}-out`;
  const artifacts = await buildLenses({ include: [dir], outDir });
  const registry: LensRegistry = (await import(pathToFileURL(path.join(outDir, "lenses.js")).href)).lenses;
  return { dir, artifacts, registry };
}

const refusal = (name: string, files: Record<string, string>) => {
  const dir = write(name, files);
  return buildLenses({ include: [dir], outDir: `${dir}-out` });
};

/** The path the build names a case's module by. */
const at = (name: string, file: string) =>
  path.relative(process.cwd(), path.join(ROOT, name.replace(/\W+/g, "-"), file));

/** A template's strings, as a tagged template passes them. */
const template = (body: string) => Object.assign([body], { raw: [body] }) as unknown as TemplateStringsArray;

describe("what the build extracts", () => {
  it("builds a lens inline in a caller whose other imports Node can't load, without running the rest", async () => {
    const body = "\n    return Position({ shares: vault.balanceOf(owner), assets: 0 });\n  ";
    const { artifacts, registry } = await build("caller", {
      "abis.ts": ABIS,
      "side-effect.ts": "(globalThis as { inlineSideEffect?: boolean }).inlineSideEffect = true;\n",
      "route.ts": `import "server-only";
import { db } from "@/db";
import "./side-effect.ts";
${SOLIDITY}import { vaultAbi } from "./abis.ts";

export const dynamic = "force-dynamic";
const Position = struct("Position { uint256 shares; uint256 assets; }");

export const positionOf = view("positionOf(address owner) returns (Position)").using({ Position, vault: vaultAbi })\`${body}\`;

export async function GET(client: never) {
  return db.save(await positionOf(client, { args: [], contracts: { vault: "0x0000000000000000000000000000000000000001" } }));
}
console.log("route loaded");
`,
    });

    expect(Object.keys(artifacts)).toEqual(["positionOf"]);
    expect((globalThis as { inlineSideEffect?: boolean }).inlineSideEffect).toBeUndefined();
    // The same lens defined here, as the app's own module defines it, has the key the build wrote.
    const same = view("positionOf(address owner) returns (Position)").using({
      Position: struct("Position { uint256 shares; uint256 assets; }"),
      vault: VAULT_ABI,
    })(template(body));
    expect(registry[lensKey(sourceOf(same)!)]).toEqual(artifacts.positionOf);
  });

  it("takes aliased and namespace imports, export lists, renames, and a child it doesn't export", async () => {
    const { artifacts, registry } = await build("forms", {
      "abis.ts": ABIS,
      "lenses.ts": `import { view as lens } from "@morpho-org/viem-dlc/solidity";
import * as sol from "@morpho-org/viem-dlc/solidity";
import { vaultAbi } from "./abis.ts";

const sharesOf = lens("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })\`return vault.balanceOf(owner);\`;
const doubleOf = sol.view("doubleOf(address owner) returns (uint256)").using({ sharesOf })\`return sharesOf(owner) * 2;\`;
export { doubleOf as doubled };
export const fromSource = doubleOf.rename({ vault: "source" });
`,
    });

    expect(Object.keys(artifacts).sort()).toEqual(["doubled", "fromSource"]);
    expect(artifacts.fromSource).toMatchObject({ slots: ["source"] });
    expect(Object.keys(registry)).toHaveLength(2);
  });

  it("builds a .rename() of a lens another module exports, and skips one that isn't a lens", async () => {
    const { artifacts } = await build("imported", {
      "abis.ts": ABIS,
      "shares.ts": `${SOLIDITY}import { vaultAbi } from "./abis.ts";
export const sharesOf = view("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })\`return vault.balanceOf(owner);\`;
`,
      "thing.ts": "export const thing = { rename: (names: object) => names };\n",
      "split.ts": `${SOLIDITY}import { sharesOf } from "./shares.ts";
import { thing } from "./thing.ts";
export const sourceSharesOf = sharesOf.rename({ vault: "source" });
export const notALens = thing.rename({ a: "b" });
`,
    });

    expect(Object.keys(artifacts).sort()).toEqual(["sharesOf", "sourceSharesOf"]);
  });

  it("builds contracts from a contract-only module, resolving their paths against it", async () => {
    const { artifacts, registry } = await build("contracts", {
      "chain/contracts.ts": `${SOLIDITY}export const Token = contract("./sol/Token.sol");\n`,
      "chain/sol/Token.sol":
        "// SPDX-License-Identifier: UNLICENSED\npragma solidity ^0.8.24;\ncontract Token { function decimals() external pure returns (uint8) { return 18; } }\n",
    });

    expect(artifacts.Token).toMatchObject({ abi: [{ name: "decimals" }] });
    expect(registry).toEqual({});
  });

  it("builds a lens in a .tsx module whose JSX it drops", async () => {
    const { artifacts } = await build("tsx", {
      "page.tsx": `${SOLIDITY}
export const answerOf = view("answerOf(uint256 x) returns (uint256)").using({})\`return x + 42;\`;

export default function Page() {
  return <div>{String(answerOf)}</div>;
}
`,
    });

    expect(Object.keys(artifacts)).toEqual(["answerOf"]);
  });

  it("keeps only what a lens reads: not an import a parameter shadows, nor a declarator beside it", async () => {
    const { artifacts } = await build("scopes", {
      "route.ts": `import { config } from "@/env";
import { env } from "@/server-env";
import { parseAbi } from "viem";
${SOLIDITY}
const connect = (e: unknown) => e;
function makeAbi(config: readonly string[]) {
  return parseAbi(config);
}
export const sharesOf = view("sharesOf(address owner) returns (uint256)").using({
  vault: makeAbi(["function balanceOf(address owner) view returns (uint256)"]),
})\`return vault.balanceOf(owner);\`, client = connect(env);
export function read(view: (n: number) => number) {
  return view(config.length);
}
`,
    });

    expect(Object.keys(artifacts)).toEqual(["sharesOf"]);
  });

  it("keeps what a default or a computed key in a pattern reads", async () => {
    const { artifacts } = await build("patterns", {
      "lenses.ts": `${SOLIDITY}const fallbackAbi = [] as const;
const slot = "vault";
function makeAbi(abi = fallbackAbi) {
  return abi;
}
const { [slot]: vaultAbi = fallbackAbi } = {} as { vault?: typeof fallbackAbi };
export const answerOf = view("answerOf(uint256 x) returns (uint256)").using({ vault: makeAbi(), other: vaultAbi })\`return x;\`;
`,
    });

    expect(artifacts.answerOf).toMatchObject({ slots: ["other", "vault"] });
  });

  it("slices a module it's given through a symlink", async () => {
    const dir = write("linked", {
      "real/route.ts": `import "server-only";
${SOLIDITY}export const answerOf = view("answerOf(uint256 x) returns (uint256)").using({})\`return x;\`;
`,
    });
    fs.symlinkSync("real", path.join(dir, "link"), "dir");

    const artifacts = await buildLenses({ include: [path.join(dir, "link/route.ts")], outDir: `${dir}-out` });
    expect(Object.keys(artifacts)).toEqual(["answerOf"]);
  });

  it("keeps every kept line where it was, multiline imports and export lists rewritten included", () => {
    const source = `import {
  contract,
  struct,
  view,
} from "@morpho-org/viem-dlc/solidity";
import {
  helper,
  other,
} from "./helpers.ts";

const answer = view("answerOf(uint256 x) returns (uint256)").using({ helper })\`return x;\`;
export {
  answer as answerOf,
  other,
};
`;
    const { slice } = extract(path.join(ROOT, "lines.ts"), source)!;
    const lines = slice.split("\n");

    expect(lines).toHaveLength(source.split("\n").length);
    expect(lines[10]).toBe(source.split("\n")[10]);
    expect(lines.slice(0, 10).join("\n")).toMatch(/import \{ view \} from "@morpho-org\/viem-dlc\/solidity";/);
    expect(lines.slice(0, 10).join("\n")).toMatch(/import \{ helper \} from "\.\/helpers\.ts";/);
    expect(lines.slice(11).join("\n")).toMatch(/export \{ answer as answerOf \};/);
  });

  it("takes a scoped() view, imported under any name, and checks the build's namespace", async () => {
    const files = {
      "IVault.sol":
        "// SPDX-License-Identifier: UNLICENSED\npragma solidity ^0.8.24;\ninterface IVault { function adapters() external view returns (address[] memory); }\n",
      "a.ts": `import { contract, scoped as inScope } from "@morpho-org/viem-dlc/solidity";
const view = inScope("@acme/pkg");
const IVault = contract("./IVault.sol");
export const adaptersOf = view("adaptersOf(address vault) returns (address[])").using({})\`return \${IVault}(vault).adapters();\`;
`,
      "b.ts": `import * as sol from "@morpho-org/viem-dlc/solidity";
const view = sol.scoped("@acme/pkg");
export const answerOf = view("answerOf(uint256 x) returns (uint256)").using({})\`return x;\`;
export const plainOf = sol.view("plainOf(uint256 x) returns (uint256)").using({})\`return x;\`;
`,
    };
    const dir = write("scoped", files);
    const artifacts = await buildLenses({ include: [dir], outDir: `${dir}-out`, namespace: "@acme/pkg" });

    expect(artifacts).toMatchObject({
      adaptersOf: { namespace: "@acme/pkg" },
      answerOf: { namespace: "@acme/pkg" },
    });
    // Fully keyed, so a namespaced build takes it unscoped.
    expect(artifacts.plainOf).not.toHaveProperty("namespace");
  });

  it("refuses an unscoped lens that reaches a relative contract() in a namespaced build, naming its file", async () => {
    const dir = write("unscoped", {
      "IVault.sol":
        "// SPDX-License-Identifier: UNLICENSED\npragma solidity ^0.8.24;\ninterface IVault { function adapters() external view returns (address[] memory); }\n",
      "a.ts": `${SOLIDITY}const IVault = contract("./IVault.sol");
export const adaptersOf = view("adaptersOf(address vault) returns (address[])").using({})\`return \${IVault}(vault).adapters();\`;
`,
    });
    await expect(buildLenses({ include: [dir], outDir: `${dir}-out`, namespace: "@acme/pkg" })).rejects.toThrow(
      `${at("unscoped", "a.ts")}:3:`,
    );
    await expect(buildLenses({ include: [dir], outDir: `${dir}-out`, namespace: "@acme/pkg" })).rejects.toThrow(
      "adaptersOf reaches contract('./IVault.sol'), whose source isn't part of its key: declare it with scoped('@acme/pkg')",
    );
  });

  it("points a solc error in an inline body at its line in the caller", async () => {
    const files = {
      "route.ts": `import "server-only";
${SOLIDITY}
export const config = { runtime: "nodejs" };

export async function GET() {
  return new Response("ok");
}

export const brokenOf = view("brokenOf(uint256 x) returns (uint256)").using({})\`
    return y;
  \`;
`,
    };
    await expect(refusal("solc-error", files)).rejects.toThrow(
      new RegExp(
        `brokenOf: solc rejected the lens\\n {2}${at("solc-error", "route.ts").replace(/[.]/g, "\\.")}:11:12: DeclarationError: Undeclared identifier\\.`,
      ),
    );
  });
});

describe("what the build refuses", () => {
  const lensOf = (name: string, using = "{}") =>
    `view("${name}(uint256 x) returns (uint256)").using(${using})\`return x;\``;

  it.each([
    [
      "a view() inside a function",
      { "a.ts": `${SOLIDITY}export function make() {\n  return ${lensOf("madeOf")};\n}\n` },
      /a\.ts:3:10: a lens is an exported top-level const whose value is a view\(…\) chain, and this view\(\) isn't one/,
    ],
    [
      "a default-exported lens",
      { "a.ts": `${SOLIDITY}export default ${lensOf("defaultOf")};\n` },
      /a\.ts:2:16: a lens is an exported top-level const/,
    ],
    [
      "a lens a helper makes",
      { "a.ts": `${SOLIDITY}const make = () => ${lensOf("madeOf")};\nexport const made = make();\n` },
      /a\.ts:2:20: a lens is an exported top-level const/,
    ],
    ["a lens in a let", { "a.ts": `${SOLIDITY}export let later = ${lensOf("laterOf")};\n` }, /a\.ts:2:20: a lens is/],
    [
      "a lens nothing exports or uses",
      { "a.ts": `${SOLIDITY}const lonely = ${lensOf("lonelyOf")};\nexport const other = ${lensOf("otherOf")};\n` },
      /a\.ts:2:1: lens lonely is neither exported nor used by an exported lens, so the build can't see it: export it/,
    ],
    [
      "a lens called but not exported",
      {
        "a.ts": `${SOLIDITY}const hidden = ${lensOf("hiddenOf")};
export const shown = ${lensOf("shownOf", "{ hidden }")};
export const read = (client: never) => hidden(client, { args: [] });
`,
      },
      /a\.ts:4:40: lens hidden is called here but not exported, and the build builds only exported lenses: export it/,
    ],
    [
      "a top-level statement using what a lens reads",
      {
        "a.ts": `${SOLIDITY}const abi = [] as object[];
export const read = ${lensOf("readOf", "{ vault: abi }")};
abi.push({ type: "function", name: "f", inputs: [], outputs: [], stateMutability: "view" });
`,
      },
      /a\.ts:4:1: this top-level statement uses abi, which a lens reads, and the build drops it/,
    ],
    [
      "a top-level statement changing an import a lens reads",
      {
        "abis.ts": ABIS,
        "a.ts": `${SOLIDITY}import { vaultAbi } from "./abis.ts";
export const read = ${lensOf("readOf", "{ vault: vaultAbi }")};
vaultAbi.reverse();
`,
      },
      /a\.ts:4:1: this top-level statement changes vaultAbi, which a lens reads, and the build drops it/,
    ],
    [
      "a change through a function called at top level",
      {
        "abis.ts": ABIS,
        "a.ts": `${SOLIDITY}import { vaultAbi } from "./abis.ts";
export const read = ${lensOf("readOf", "{ vault: vaultAbi }")};
function extend() {
  Object.assign(vaultAbi, { extra: true });
}
extend();
`,
      },
      /a\.ts:7:1: this top-level statement changes vaultAbi \(at .*a\.ts:5:3\), which a lens reads, and the build drops it/,
    ],
    [
      "a change through a function a dropped declaration calls",
      {
        "a.ts": `${SOLIDITY}const Position = struct("Position { uint256 shares; uint256 assets; }");
export const read = view("readOf(uint256 x) returns (Position)").using({ Position })\`return Position(x, x);\`;
const register = () => {
  (Position as { registered?: boolean }).registered = true;
};
export const registered = register();
`,
      },
      /a\.ts:7:1: this top-level statement changes Position \(at .*a\.ts:5:3\)/,
    ],
    [
      "a global a dropped import may set",
      {
        "globals.ts": "(globalThis as { ABI?: unknown }).ABI = [];\n",
        "a.ts": `${SOLIDITY}import "./globals.ts";
export const read = ${lensOf("readOf", "{ vault: (globalThis as { ABI: [] }).ABI }")};
`,
      },
      /a\.ts:3:1: read reads the global globalThis, and the build drops import "\.\/globals\.ts", which may set it: import what the lens reads instead/,
    ],
    [
      "a dynamic import() a lens reads",
      {
        "abis.ts": ABIS,
        "a.ts": `${SOLIDITY}const abis = await import("./abis.ts");
export const read = ${lensOf("readOf", "{ vault: abis.vaultAbi }")};
`,
      },
      /a\.ts:2:20: a dynamic import\(\) in abis, which a lens reads; the build can't evaluate it/,
    ],
    [
      "JSX a lens reads",
      {
        "a.tsx": `${SOLIDITY}const element = <div />;
export const read = ${lensOf("readOf", "{ vault: [element] as never }")};
`,
      },
      /a\.tsx:2:17: JSX in element, which a lens reads; the build can't evaluate it/,
    ],
    [
      "an enum a lens reads",
      {
        "a.ts": `${SOLIDITY}enum Kind { A }
export const read = ${lensOf("readOf", "{ vault: [Kind] as never }")};
`,
      },
      /a\.ts:2:1: an enum or namespace, which Node can't strip in Kind, which a lens reads/,
    ],
    [
      "a dependency without its extension",
      {
        "abis.ts": ABIS,
        "a.ts": `${SOLIDITY}import { vaultAbi } from "./abis";
export const read = ${lensOf("readOf", "{ vault: vaultAbi }")};
`,
      },
      /a\.ts: Cannot find module '.*abis' imported from .*a\.ts\n {2}lens dependencies must be importable by Node: add the \.ts extension, or move it to a module without app imports/,
    ],
    [
      "a dependency that imports what only the app resolves",
      {
        "abis.ts": `import "@/config";\n${ABIS}`,
        "a.ts": `${SOLIDITY}import { vaultAbi } from "./abis.ts";
export const read = ${lensOf("readOf", "{ vault: vaultAbi }")};
`,
      },
      /a\.ts: Cannot find package '@\/config' imported from .*abis\.ts\n {2}lens dependencies must be importable by Node/,
    ],
    [
      "two exports of one name",
      {
        "a.ts": `${SOLIDITY}export const answerOf = ${lensOf("answerOf")};\n`,
        "b.ts": `${SOLIDITY}export const answerOf = ${lensOf("answerOf")};\n`,
      },
      /two exports named answerOf, at .*a\.ts:2 and .*b\.ts:2: a build's lenses and contracts each need their own name/,
    ],
    [
      "a scoped() whose namespace isn't a string literal",
      {
        "a.ts": `import { scoped } from "@morpho-org/viem-dlc/solidity";
const name = "@acme/pkg";
const view = scoped(name);
export const answerOf = ${lensOf("answerOf")};
`,
      },
      /a\.ts:3:14: scoped\(\) takes the namespace as a string literal, like scoped\('@acme\/pkg'\), so the build can read it/,
    ],
    [
      "a view() chain that isn't a lens once evaluated",
      { "a.ts": `${SOLIDITY}export const unfinished = view("unfinishedOf(uint256 x) returns (uint256)").using({});\n` },
      /a\.ts:2: unfinished isn't a lens once evaluated/,
    ],
  ])("refuses %s", async (name, files, message) => {
    await expect(refusal(name, files as Record<string, string>)).rejects.toThrow(message);
  });
});

it("refuses an include that matches nothing, rather than empty the registry", async () => {
  await expect(buildLenses({ include: ["test/solidity/no-such-dir/**/*.ts"], outDir: `${ROOT}-none` })).rejects.toThrow(
    "include: test/solidity/no-such-dir/**/*.ts matches nothing",
  );
});

describe("what a slice can't see, the registry makes loud", () => {
  it("misses a lens whose ABI a dropped side-effect import changes, rather than read another", async () => {
    const files = {
      "abis.ts": ABIS,
      "patch.ts": `import { vaultAbi } from "./abis.ts";
(vaultAbi as unknown as object[]).push({ type: "function", name: "extra", inputs: [], outputs: [], stateMutability: "view" });
`,
      "route.ts": `${SOLIDITY}import "./patch.ts";
import { vaultAbi } from "./abis.ts";
export const sharesOf = view("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })\`return vault.balanceOf(owner);\`;
`,
    };
    const { dir, registry } = await build("patched", files);
    // The app runs the patch: its lens's source differs from the one the build saw, and so does its key.
    const { sharesOf } = await import(pathToFileURL(path.join(dir, "route.ts")).href);
    const client = createPublicClient({ transport: deployless(custom({ request: async () => null })) }).extend(
      withLenses(registry),
    ) as LensRegistryClient;

    await expect(
      sharesOf(client, { args: [], contracts: { vault: "0x0000000000000000000000000000000000000001" } }),
    ).rejects.toThrow(/^sharesOf\(…\)@0x[0-9a-f]{32} isn't in this client's lenses: run the lens build/);
  });
});
