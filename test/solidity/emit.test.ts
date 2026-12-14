/** The Solidity the build emits, and how it refuses what it cannot build. */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

import { type Abi, createPublicClient, custom, encodeAbiParameters } from "viem";
import { describe, expect, it, vi } from "vitest";

import { toolchain } from "../../src/solidity/build/compile.js";
import { buildLenses } from "../../src/solidity/build/index.js";
import { buildNamespace } from "../../src/solidity/build/namespace.js";
import {
  type ComposableLens,
  type ContractSource,
  contract,
  type Lens,
  type LensRegistry,
  type LensRegistryClient,
  type Struct,
  scoped,
  struct,
  view,
  withLenses,
} from "../../src/solidity/index.js";
import { lensKey, sourceOf } from "../../src/solidity/lens.js";

import { tokenAbi, vaultAbi } from "./fixtures/author/src/abis.ts";
import { flowOf, IMarkets, marketOf } from "./fixtures/author/src/markets.ts";
import {
  adaptersOf,
  balancesOf,
  IVault,
  legsOf,
  MockVault,
  positionOf,
  sharesOf,
  splitOf,
  timelockOf,
} from "./fixtures/author/src/vaults.ts";
import { AUTHOR_LENS_MODULES, linkAuthorRuntime, TSC } from "./helpers/author.js";

const OUT_DIR = "test/solidity/.generated/emit";
/** The fixture's lenses build into `OUT_DIR`, and this file's into `LOCAL_OUT_DIR`: a build takes one module's. */
const LOCAL_OUT_DIR = `${OUT_DIR}-local`;
const solidity = (name: string) =>
  fs.readFileSync(
    fs.existsSync(`${OUT_DIR}/${name}.sol`) ? `${OUT_DIR}/${name}.sol` : `${LOCAL_OUT_DIR}/${name}.sol`,
    "utf8",
  );
const Position = struct("Position { uint256 shares; uint256 assets; }");
const Leg = struct("Leg { address token; uint256 amount; }");

/** A lens whose body is a string, for lenses the tests only build or refuse. */
const stringLens = (
  signature: string,
  using: Readonly<Record<string, Abi | ComposableLens | Struct | ContractSource>>,
  body = "return 0;",
) =>
  view(
    (signature.includes(" returns (")
      ? signature
      : `${signature} returns (uint256)`) as "f(uint256 x) returns (uint256)",
  ).using(using)(Object.assign([body], { raw: [body] }) as unknown as TemplateStringsArray) as unknown as Lens;

const answer = stringLens("answerOf(uint256 x)", {}, "return x + 42;");
const shares = stringLens("sharesOf(address owner)", { vault: vaultAbi }, "return vault.balanceOf(owner);");
const Vault = contract("./fixtures/author/src/contracts/IVault.sol");

describe("emitted source", () => {
  const artifacts = {
    ...buildNamespace({ positionOf, splitOf, balancesOf, legsOf, adaptersOf, timelockOf, marketOf, flowOf }, OUT_DIR),
    ...buildNamespace(
      {
        shared: stringLens(
          "sharedOf(address owner)",
          { first: sharesOf, second: sharesOf },
          "return first(owner) + second(owner);",
        ),
        pair: stringLens(
          "pairOf(address owner)",
          { vault: vaultAbi, source: vaultAbi, here: sharesOf, there: sharesOf.rename({ vault: "source" }) },
          "return here(owner) + there(owner);",
        ),
        inherited: stringLens("inheritedOf(address owner)", { sharesOf }, "return sharesOf(owner) * 2;"),
        ratio: stringLens(
          "ratioOf(address owner)",
          { vault: vaultAbi, token: tokenAbi },
          "return vault.balanceOf(owner) / token.balanceOf(owner);",
        ),
        ordered: stringLens(
          "orderedOf(address owner) returns (Ordered)",
          { Ordered: struct("Ordered { uint256 z; address a; bool m; }"), vault: vaultAbi },
          "return Ordered({ z: vault.balanceOf(owner), a: owner, m: true });",
        ),
        answer,
        // An export, its contract and its entry point can share a name, and authors can use names like generated ones.
        balanceOf: stringLens("balanceOf(address owner)", { vault: vaultAbi }, "return vault.balanceOf(owner);"),
        Position: stringLens(
          "positionOf(address slot0) returns (Position)",
          { Position, I0: vaultAbi, Lens: vaultAbi },
          "uint256 shares = I0.balanceOf(slot0); return Position(shares, Lens.convertToAssets(shares));",
        ),
      },
      LOCAL_OUT_DIR,
    ),
  };

  it("builds every lens, merging slots by name into constructor arguments in alphabetical order", () => {
    expect(Object.fromEntries(Object.entries(artifacts).map(([name, { slots }]) => [name, slots]))).toEqual({
      positionOf: ["vault"],
      splitOf: ["source", "vault"],
      balancesOf: ["vault"],
      legsOf: ["vault"],
      adaptersOf: [],
      timelockOf: [],
      marketOf: ["markets"],
      flowOf: ["markets"],
      shared: ["vault"],
      pair: ["source", "vault"],
      inherited: ["vault"],
      ratio: ["token", "vault"],
      ordered: ["vault"],
      answer: [],
      balanceOf: ["vault"],
      Position: ["I0", "Lens"],
    });
    expect(artifacts.splitOf.abi.find((item) => item.type === "constructor")).toMatchObject({
      inputs: [
        { type: "address", name: "source" },
        { type: "address", name: "vault" },
      ],
    });
  });

  it.each([
    ["positionOf", "constructor(I$vault vault) {", ["interface I$vault"]],
    ["splitOf", "constructor(I$source source, I$source vault) {", ["interface I$source"]],
    ["ratio", "constructor(I$token token, I$vault vault) {", ["interface I$token", "interface I$vault"]],
    ["answer", "constructor() {", null],
  ])("declares %s's constructor and one interface per distinct ABI", (name, signature, interfaces) => {
    expect(solidity(name)).toContain(signature);
    expect(solidity(name).match(/^interface \S+/gm)).toEqual(interfaces);
  });

  const helper = (name: string, slot: string, output = "uint256", type = "I$source") =>
    `function ${name}(address owner) internal view returns (${output}) {\n    ${type} vault = slot$${slot};`;
  it.each([
    ["splitOf", [helper("sharesOf$", "source"), helper("splitOf$", "vault", "Position memory")]],
    ["pair", [helper("sharesOf$", "vault"), helper("sharesOf$1", "source")]],
    ["shared", ["first = sharesOf$;", "second = sharesOf$;"]],
    ["inherited", [`${helper("sharesOf$", "vault", "uint256", "I$vault")}\n    return vault.balanceOf(owner);`]],
    [
      "legsOf",
      [
        'import {IVault} from "../../fixtures/author/src/contracts/IVault.sol";',
        "  IVault private immutable slot$vault;",
        "  constructor(IVault vault) {",
        "    IVault vault = slot$vault;",
      ],
    ],
    ["adaptersOf", ["    return IVault(vault).adapters();"]],
    [
      "marketOf",
      [
        'import {IMarkets, Flow} from "../../fixtures/author/src/contracts/IMarkets.sol";',
        "  function marketOf(bytes32 id) external view returns (IMarkets.Market memory) {",
      ],
    ],
    ["flowOf", ["  function flowOf(bytes32 id) external view returns (Flow memory) {"]],
    ["timelockOf", ["    return IVault(vault).timelock(IVault.submitCap.selector);"]],
  ])("binds each helper in %s to the root's slots, once per lens and binding", (name, snippets) => {
    for (const snippet of snippets) expect(solidity(name)).toContain(snippet);
    if (name === "marketOf" || name === "flowOf")
      expect(solidity(name)).not.toMatch(/^ {2}struct (Market|Params|Flow) \{/m);
    if (name === "shared") expect(solidity(name)).not.toContain("sharesOf$1");
  });

  it("copies each body verbatim, before one external function, with interfaces naming tuples", () => {
    const text = solidity("positionOf");
    expect(text).toContain(
      "    I$vault vault = slot$vault;\n    function (address) internal view returns (uint256) sharesOf = sharesOf$;\n    uint256 shares = sharesOf(owner);\n    return Position({ shares: shares, assets: vault.convertToAssets(shares) });\n  \n  }",
    );
    expect(text.slice(text.indexOf("contract $Lens")).split(" external ")).toHaveLength(2);
    expect(text).toContain("  struct MarketConfig { uint184 cap; bool enabled; uint64 removableAt; }\n");
    expect(text).toContain("  struct Tuple { uint192 value; uint64 validAt; }\n");
    // A slot's interface declares every function, so a body can take a setter's selector.
    expect(text).toContain("  function submitCap(Tuple$1 calldata, uint256) external;\n");
    expect(artifacts.positionOf.abi.filter((item) => item.type === "function")).toMatchObject([
      { name: "positionOf", stateMutability: "view", inputs: [{ name: "owner", type: "address" }] },
    ]);
  });

  it.each([
    ["adaptersOf", "adapters"],
    ["positionOf", ""],
  ] as const)("names %s's output in its ABI as its signature does", (name, output) => {
    expect(artifacts[name].abi.find((item) => item.type === "function")).toMatchObject({ outputs: [{ name: output }] });
  });

  it("returns a struct as one tuple with its fields in declaration order", () => {
    expect(artifacts.ordered.abi.find((item) => item.type === "function")).toMatchObject({
      outputs: [
        {
          type: "tuple",
          internalType: "struct $Lens.Ordered",
          components: [{ name: "z" }, { name: "a" }, { name: "m" }],
        },
      ],
    });
  });

  it("writes each lens's artifact into the registry under its key, once per key", async () => {
    const registry = (await import(pathToFileURL(path.resolve(OUT_DIR, "lenses.js")).href)).lenses;
    expect(registry).toEqual(
      Object.fromEntries(
        [positionOf, splitOf, balancesOf, legsOf, adaptersOf, timelockOf, marketOf, flowOf].map((lens, i) => [
          lensKey(sourceOf(lens)!),
          Object.values(artifacts)[i],
        ]),
      ),
    );
    const js = fs.readFileSync(`${OUT_DIR}/lenses.js`, "utf8");
    expect(js).toContain(`  // splitOf\n  "${lensKey(sourceOf(splitOf)!)}": {"abi":`);
    expect(fs.readFileSync(`${OUT_DIR}/lenses.d.ts`, "utf8")).toBe(
      [
        "// Generated by buildLenses. Do not edit.",
        'import type { LensRegistry } from "@morpho-org/viem-dlc/solidity";',
        "",
        "export declare const lenses: LensRegistry;",
        "",
      ].join("\n"),
    );
    // Lenses aren't in index.js and index.d.ts, which hold the contracts.
    expect(fs.readFileSync(`${OUT_DIR}/index.d.ts`, "utf8")).not.toContain("splitOf");
    expect(fs.readFileSync(`${OUT_DIR}/index.js`, "utf8")).not.toMatch(/^export /m);
    expect(JSON.parse(fs.readFileSync(`${OUT_DIR}/splitOf.json`, "utf8"))).toEqual(artifacts.splitOf);
    expect(solidity("balancesOf")).toContain(
      "  struct Key { bytes32 id; address user; }\n  struct Leg { address token; uint256 amount; }\n  struct Balances { uint256 total; Leg[] legs; }\n",
    );
    expect(solidity("balancesOf")).toContain(
      "  function balancesOf(Key memory key) external view returns (Balances memory) {",
    );
  });

  it("writes two exports of one source under one key, naming both", () => {
    const outDir = `${OUT_DIR}-twins`;
    const built = buildNamespace({ one: answer, two: answer }, outDir);
    expect(built.one).toEqual(built.two);
    const js = fs.readFileSync(`${outDir}/lenses.js`, "utf8");
    expect(js).toContain(`  // one, two\n  "${lensKey(sourceOf(answer)!)}": `);
    expect(js.match(/^ {2}"0x/gm)).toHaveLength(1);
  });
});

describe("what builds and what doesn't", () => {
  const build = <const lenses extends Parameters<typeof buildNamespace>[0]>(lenses: lenses) =>
    buildNamespace(lenses, `${OUT_DIR}-refused`);
  /** Reverses the key order of every object, at every level. */
  const reverseKeys = (value: unknown): unknown =>
    Array.isArray(value)
      ? value.map(reverseKeys)
      : typeof value === "object" && value !== null
        ? Object.fromEntries(
            Object.entries(value)
              .reverse()
              .map(([key, field]) => [key, reverseKeys(field)]),
          )
        : value;
  const keysReversed = reverseKeys(vaultAbi) as typeof vaultAbi;

  it("permutes key order at every level, for the merge below", () => {
    const market = keysReversed.find((item) => item.type === "function" && item.name === "market");
    expect([Object.keys(market!)[0], Object.keys(market!.outputs[0].components[0])[0]]).toEqual([
      "outputs",
      "components",
    ]);
  });

  it.each([
    [
      "ABIs that differ only in key order",
      { vault: keysReversed, sharesOf },
      "return sharesOf(owner) + vault.balanceOf(owner);",
      ["vault"],
    ],
    [
      "ABIs that differ only in the order of their items",
      { vault: [...vaultAbi].reverse(), sharesOf },
      "return sharesOf(owner) + vault.balanceOf(owner);",
      ["vault"],
    ],
    [
      "a deep-equal copy of a slot's ABI",
      { vault: JSON.parse(JSON.stringify(vaultAbi)), sharesOf },
      "return sharesOf(owner);",
      ["vault"],
    ],
    [
      "a renamed child's slot, which brings the child's ABI",
      { vault: vaultAbi, sharesOf: sharesOf.rename({ vault: "source" }) },
      "return sharesOf(owner) + vault.balanceOf(owner);",
      ["source", "vault"],
    ],
    [
      "a rename to undefined, which keeps the slot",
      { vault: vaultAbi, sharesOf: sharesOf.rename({ vault: undefined }) },
      "return sharesOf(owner);",
      ["vault"],
    ],
    ["a body ending in a // comment", {}, "return 7; // default", []],
    [
      "fixed-size arrays in the input, the output and a field",
      { Leg, Pair: struct("Pair { Leg[2] legs; uint256[3] sums; }") },
      "Pair[2] memory pairs; pairs[0].sums = xs; pairs[1].legs[0] = Leg(address(0), xs[1]); return pairs;",
      [],
      "fixedOf(uint256[3] xs) returns (Pair[2])",
    ],
    ["a named output the body assigns", {}, "answer = x * 2;", [], "doubleOf(uint256 x) returns (uint256 answer)"],
    [
      "a signature over several lines",
      { Leg },
      "return Leg(owner, 1);",
      [],
      "legOf(\n    address owner\n  ) returns (\n    Leg\n  )",
    ],
    [
      "a struct of 22 fields over 24 lines",
      { Wide: struct(`Wide {\n${Array.from({ length: 22 }, (_, i) => `    uint256 f${i};`).join("\n")}\n  }`) },
      "Wide memory wide; wide.f21 = x; return wide;",
      [],
      "wideOf(uint256 x) returns (Wide)",
    ],
  ])("builds %s", (_, using, body, slots, signature = "builtOf(address owner)") => {
    expect(build({ built: stringLens(signature, using, body) }).built.slots).toEqual(slots);
  });

  it("composes chained renames like a single one", () => {
    const body = "return sharesOf(owner) + vault.balanceOf(owner);";
    const { single, chained } = build({
      single: stringLens(
        "renamedOf(address owner)",
        { vault: vaultAbi, sharesOf: sharesOf.rename({ vault: "source" }) },
        body,
      ),
      chained: stringLens(
        "renamedOf(address owner)",
        { vault: vaultAbi, sharesOf: sharesOf.rename({ vault: "x" }).rename({ x: "source" }) },
        body,
      ),
    });

    expect(chained).toEqual({ ...single, slots: ["source", "vault"] });
  });

  const cyclic: Record<string, ComposableLens> = {};
  const loop = stringLens("loopOf(address owner)", cyclic, "return again(owner);");
  cyclic.again = loop;

  it.each([
    ["a cycle", { loop }, "loop: the lenses form a cycle: loop → again"],
    [
      "one struct name with two layouts",
      {
        conflict: stringLens("conflictOf(address owner) returns (Position)", {
          Position: struct("Position { uint256 shares; }"),
          positionOf,
        }),
      },
      "conflict: struct Position has two layouts: struct Position { uint256 shares; uint256 assets; } and struct Position { uint256 shares; }",
    ],
    [
      "a parent and child slot with different ABIs",
      { mixed: stringLens("mixedOf(address owner)", { vault: tokenAbi, sharesOf }) },
      "mixed: slot vault has two different ABIs in mixedOf(address owner)",
    ],
    [
      "a slot that is a contract in one lens and an ABI in another",
      { typed: stringLens("typedOf(address owner)", { vault: vaultAbi, legsOf }) },
      "typed: slot vault has two different ABIs in typedOf(address owner)",
    ],
    [
      "two contracts of one name from different files",
      {
        twins: stringLens("twinsOf(address owner)", {
          vault: IVault,
          other: contract("./fixtures/author/src/contracts/MetadataLib.sol", "IVault"),
        }),
      },
      "twins: two contracts named IVault: test/solidity/fixtures/author/src/contracts/IVault.sol and test/solidity/fixtures/author/src/contracts/MetadataLib.sol",
    ],
    [
      "two children's slots with different ABIs",
      {
        siblings: stringLens("siblingsOf(address owner)", {
          sharesOf,
          tokens: stringLens("tokensOf(address owner)", { vault: tokenAbi }),
        }),
      },
      "siblings: slot vault has two different ABIs in siblingsOf(address owner)",
    ],
    [
      "a renamed slot whose ABI differs from the parent's",
      {
        conflicting: stringLens("conflictingOf(address owner)", {
          source: tokenAbi,
          sharesOf: sharesOf.rename({ vault: "source" }),
        }),
      },
      "conflicting: slot source has two different ABIs in conflictingOf(address owner)",
    ],
    [
      "a rename of a slot the child doesn't have",
      {
        unknown: stringLens("unknownOf(address owner)", {
          vault: vaultAbi,
          // @ts-expect-error sharesOf has no slot named nope
          sharesOf: sharesOf.rename({ nope: "vault" }),
        }),
      },
      "unknown: sharesOf.rename({ nope: 'vault' }) in unknownOf(address owner) returns (uint256) renames a slot sharesOf(address owner) returns (uint256) doesn't have",
    ],
    [
      "a .using value that is neither an ABI nor a lens",
      {
        captured: stringLens("capturedOf(address owner)", {
          // @ts-expect-error .using takes ABIs, contracts, structs and lenses
          other: { address: "0x01", abi: vaultAbi },
        }),
      },
      "captured: .using({ other }) in capturedOf(address owner) returns (uint256) is neither an ABI, a contract, a struct nor a lens",
    ],
    [
      "a struct whose layout differs from its declaration",
      {
        mismatched: stringLens("mismatchedOf(bytes32 id) returns (Market)", {
          Market: struct("Market { bytes32 id; uint256 x; }").from(IMarkets),
        }),
      },
      "mismatched: struct Market { bytes32 id; uint256 x; } differs from struct IMarkets.Market { bytes32 id; struct IMarkets.Params[] params; struct Flow last; } in test/solidity/fixtures/author/src/contracts/IMarkets.sol",
    ],
    [
      "a declared struct whose field is a struct the lens declares",
      {
        nested: stringLens("nestedOf(bytes32 id) returns (Market)", {
          Market: struct("Market { bytes32 id; Params[] params; Flow last; }").from(IMarkets),
          Params: struct("Params { address loan; uint256 lltv; }"),
          Flow: struct("Flow { address from; uint256 amount; }").from(IMarkets),
        }),
      },
      /nested: struct Market \{ bytes32 id; Params\[\] params; Flow last; \} differs from struct IMarkets\.Market/,
    ],
    [
      "a struct its contract's file doesn't declare",
      {
        undeclared: stringLens("undeclaredOf(uint256 x) returns (Nope)", {
          Nope: struct("Nope { uint256 x; }").from(IMarkets),
        }),
      },
      "undeclared: struct Nope is declared neither in IMarkets nor at file level in test/solidity/fixtures/author/src/contracts/IMarkets.sol",
    ],
    [
      "a copy of a declared struct, as solc does: .from is what returns it as it is",
      {
        copied: stringLens(
          "copiedOf(bytes32 id) returns (Market)",
          {
            Market: struct("Market { bytes32 id; Params[] params; Flow last; }"),
            Params: struct("Params { address loan; uint256 lltv; }"),
            Flow: struct("Flow { address from; uint256 amount; }"),
            markets: IMarkets,
          },
          "return markets.market(id);",
        ),
      },
      /copied: solc rejected the lens\n.*TypeError: Return argument type struct IMarkets\.Market memory is not implicitly convertible/,
    ],
  ])("refuses %s, naming the export", (_, lenses, message) => {
    expect(() => build(lenses)).toThrow(message);
  });

  it("refuses exports that aren't lenses, naming each", () => {
    // @ts-expect-error the lenses module exports lenses only
    expect(() => build({ answer, Position, version: 7 })).toThrow(
      "the lenses module exports lenses and contracts only, and these exports aren't: Position, version",
    );
  });

  it("tells apart structs of one name from different contracts of one file, and merges one struct reached twice", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-sides-"));
    const file = path.join(dir, "Sides.sol");
    fs.writeFileSync(
      file,
      "// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\nstruct Shared { uint256 y; }\n" +
        "interface ILeft { struct Config { uint256 x; } function left() external view returns (Config memory); }\n" +
        "interface IRight { struct Config { uint256 x; } function right() external view returns (Config memory); }\n",
    );
    const [ILeft, IRight] = [contract(file, "ILeft"), contract(file, "IRight")];
    const leftOf = stringLens(
      "leftOf(uint256 x) returns (Config)",
      { Config: struct("Config { uint256 x; }").from(ILeft), left: ILeft },
      "return left.left();",
    );
    const rightOf = stringLens(
      "rightOf(uint256 x) returns (Config)",
      { Config: struct("Config { uint256 x; }").from(IRight), right: IRight },
      "return right.right();",
    );
    const sharedVia = (side: ContractSource) =>
      stringLens(
        "sharedOf(uint256 x) returns (Shared)",
        { Shared: struct("Shared { uint256 y; }").from(side) },
        "return Shared(x);",
      );
    const options = { cacheDir: path.join(dir, "cache") };

    expect(() =>
      buildNamespace(
        { both: stringLens("bothOf(uint256 x)", { leftOf, rightOf }, "return leftOf(x).x + rightOf(x).x;") },
        path.join(dir, "both"),
        options,
      ),
    ).toThrow(
      `both: struct Config means both ILeft.Config and IRight.Config in ${path.relative(process.cwd(), file)}: a lens can use only one struct of a name`,
    );
    expect(
      buildNamespace(
        {
          twice: stringLens(
            "twiceOf(uint256 x)",
            { a: sharedVia(ILeft), b: sharedVia(IRight), leftOf },
            "return a(x).y + b(x).y + leftOf(x).x;",
          ),
        },
        path.join(dir, "twice"),
        options,
      ).twice.slots,
    ).toEqual(["left"]);
  });

  it("maps a solc error inside a body to the author file and line", () => {
    const broken = view("brokenOf(address owner) returns (uint256)").using({ vault: vaultAbi })`
      uint256 shares = vault.balanceOf(owner);
      return vault.convertToAsset(shares);
    `;
    const source = fs.readFileSync("test/solidity/emit.test.ts", "utf8").split("\n");
    const line = source.findIndex((text) => text.includes("vault.convertToAsset(shares)")) + 1;
    const column = source[line - 1]!.indexOf("vault.convertToAsset") + 1;

    expect(() => build({ broken })).toThrow(
      `broken: solc rejected the lens\n  test/solidity/emit.test.ts:${line}:${column}: TypeError: Member "convertToAsset" not found`,
    );
    expect(fs.readFileSync(`${OUT_DIR}-refused/broken.sol`, "utf8")).toContain("vault.convertToAsset(shares)");
  });

  it("maps a solc error after a substitution to the author file and line", () => {
    const afterIVault = view("afterOf(address vault) returns (uint256)").using({})`
      return ${IVault}(vault).adapters().length + nope;
    `;
    const source = fs.readFileSync("test/solidity/emit.test.ts", "utf8").split("\n");
    const line = source.findIndex((text) => text.includes("adapters().length + nope")) + 1;
    const column = source[line - 1]!.indexOf("nope;") + 1;

    expect(() => build({ afterIVault })).toThrow(
      `afterIVault: solc rejected the lens\n  test/solidity/emit.test.ts:${line}:${column}: DeclarationError: Undeclared identifier.`,
    );
  });

  it.each([
    ["a struct name with $", () => struct("$Lens { uint256 x; }"), /write a struct like/],
    // @ts-expect-error a struct has a name and a body
    ["a struct without a body", () => struct("Leg"), /write a struct like/],
    ["a function name with $", () => view("f$(uint256 x) returns (uint256)"), /one named input and one output/],
    ["an input name with $", () => view("f(uint256 $x) returns (uint256)"), /one named input and one output/],
    // @ts-expect-error a lens has exactly one input
    ["two inputs", () => view("f(uint256 x, uint256 y) returns (uint256)"), /one named input and one output/],
    // @ts-expect-error the input is named
    ["an unnamed input", () => view("f(uint256) returns (uint256)"), /one named input and one output/],
    // @ts-expect-error a lens input is a type, not an inline tuple
    ["a tuple input", () => view("f((uint256 a) x) returns (uint256)"), /one named input and one output/],
    // @ts-expect-error a lens has an output
    ["no output", () => view("f(uint256 x)"), /one named input and one output/],
    // @ts-expect-error a lens has exactly one output
    ["two outputs", () => view("f(uint256 x) returns (uint256, uint256)"), /one named input and one output/],
    // @ts-expect-error lens signatures name types only
    ["a data location on the output", () => view("f(uint256 x) returns (uint256[] memory)"), /drop the data location/],
    // @ts-expect-error lens signatures name types only
    ["a data location on the input", () => view("f(uint256[] memory xs) returns (uint256)"), /drop the data location/],
    // @ts-expect-error lens signatures name types only
    ["calldata", () => view("f(bytes calldata b) returns (uint256)"), /drop the data location/],
    // @ts-expect-error lens signatures name types only
    ["storage", () => view("f(uint256 x) returns (bytes storage b)"), /drop the data location/],
    [
      "a struct the signature names but .using doesn't hold",
      () => stringLens("f(Key key)", {}),
      "f(Key key) returns (uint256): struct Key, which the signature names, isn't in .using",
    ],
    [
      "a struct another struct names but .using doesn't hold",
      () =>
        stringLens("f(uint256 x) returns (Balances)", { Balances: struct("Balances { uint256 total; Leg[] legs; }") }),
      "f(uint256 x) returns (Balances): struct Leg, which Balances names, isn't in .using",
    ],
    ["a type abitype doesn't know", () => stringLens("f(uint7 x)", {}), /^f\(uint7 x\) returns \(uint256\): /],
    [
      "a struct under another name in .using",
      () => stringLens("f(uint256 x)", { Other: Position }),
      "f(uint256 x) returns (uint256): .using({ Other }) names struct Position",
    ],
    [
      "a .using name with $",
      () => stringLens("f(uint256 x)", { $I0: answer }),
      /\.using\(\{ \$I0 \}\) is not a name without \$/,
    ],
    [
      "a substitution that isn't a contract",
      // @ts-expect-error a substitution is a contract() value
      () => view("f(uint256 x) returns (uint256)").using({})`return ${1};`,
      /a \$\{\} substitution is a contract\(\) value/,
    ],
    [
      "an ABI substitution",
      // @ts-expect-error a substitution is a contract() value, not an ABI
      () => view("f(uint256 x) returns (uint256)").using({})`return ${vaultAbi}.submitCap.selector;`,
      /a \$\{\} substitution is a contract\(\) value/,
    ],
  ])("refuses %s where the lens is defined", (_, define, message) => {
    expect(define).toThrow(message);
  });
});

describe("buildLenses", () => {
  const outDir = `${OUT_DIR}-module`;
  linkAuthorRuntime();

  it("builds the lenses and contracts the modules it includes define, by file or glob, and checks them", async () => {
    fs.rmSync(outDir, { recursive: true, force: true });
    const artifacts = await buildLenses({ include: AUTHOR_LENS_MODULES, outDir });

    expect(Object.keys(artifacts)).toEqual(
      expect.arrayContaining(["marketOf", "MockMarkets", "sharesOf", "MockVault", "doubleSharesOf"]),
    );
    expect(fs.readFileSync(`${outDir}/index.js`, "utf8")).toMatch(
      /^\/\/ buildLenses files: \[.*"lenses\.js","lenses\.d\.ts"\]$/m,
    );
    const glob = "test/solidity/fixtures/author/src/{markets,vaults,portfolio}.ts";
    await expect(buildLenses({ include: [glob], outDir, check: true })).resolves.toEqual(artifacts);
    fs.writeFileSync(`${outDir}/lenses.d.ts`, "export {};\n");
    await expect(buildLenses({ include: AUTHOR_LENS_MODULES, outDir, check: true })).rejects.toThrow(
      `the lenses in ${outDir} are out of date; build them again:\n  stale: ${outDir}/lenses.d.ts`,
    );
  });

  it("refuses a directory whose modules write view() where the build can't see it", async () => {
    await expect(buildLenses({ include: ["test/solidity/fixtures/author/src"], outDir, check: true })).rejects.toThrow(
      /^test\/solidity\/fixtures\/author\/src\/checks\.ts:\d+:\d+: a lens is an exported top-level const whose value is a view\(…\) chain, and this view\(\) isn't one: the build can't see it$/,
    );
  });
});

describe("namespaces", () => {
  const answerIn = (define: typeof view) => define("answerOf(uint256 x) returns (uint256)").using({})`return x + 42;`;
  const registryOf = async (outDir: string): Promise<LensRegistry> =>
    (await import(`${pathToFileURL(path.resolve(outDir, "lenses.js")).href}?${Date.now()}`)).lenses;

  const line = (marker: string) =>
    fs
      .readFileSync(fileURLToPath(import.meta.url), "utf8")
      .split("\n")
      .findIndex((text) => text.includes(marker)) + 1;
  const at = (marker: string) => `test/solidity/emit.test.ts:${line(marker)}:`;
  const buildIn = (lenses: Parameters<typeof buildNamespace>[0]) =>
    buildNamespace(lenses, `${OUT_DIR}-scope`, { namespace: "@acme/pkg" });

  it("lets a namespaced build take an unscoped lens its key fully describes", () => {
    const keyed = view("keyedOf(address owner) returns (Position)").using({ Position, vault: vaultAbi })`
      return Position(vault.balanceOf(owner), 0);
    `;
    expect(buildIn({ keyed }).keyed).not.toHaveProperty("namespace");
  });

  it("refuses an unscoped lens that reaches a relative contract(), itself or through a child, at its line", () => {
    const slot = view("slotOf(address owner) returns (uint256)").using({ vault: Vault })`return 0;`; // slot lens
    const child = view("childOf(address v) returns (address[])").using({})`return ${Vault}(v).adapters();`;
    const parent = view("parentOf(address v) returns (uint256)").using({ child })`return child(v).length;`; // parent lens
    const scopedChild = scoped("@acme/pkg")("scopedOf(address v) returns (address[])").using({})`
      return ${Vault}(v).adapters();
    `;
    const viaScoped = view("viaOf(address v) returns (uint256)").using({ scopedChild })`return scopedChild(v).length;`;

    expect(() => buildIn({ slot })).toThrow(`${at("// slot lens")}`);
    expect(() => buildIn({ slot })).toThrow(
      "slot reaches contract('./fixtures/author/src/contracts/IVault.sol'), whose source isn't part of its key: declare it with scoped('@acme/pkg')",
    );
    expect(() => buildIn({ parent })).toThrow(
      new RegExp(
        `^${at("// parent lens").replace(/\./g, "\\.")}\\d+: parent reaches contract\\('\\./fixtures/author/src/contracts/IVault\\.sol'\\)`,
      ),
    );
    // A scoped child keys its own contract().
    expect(buildIn({ viaScoped }).viaScoped).toMatchObject({ slots: [] });
  });

  it("refuses a lens of another namespace in a namespaced build", () => {
    const other = scoped("@other/pkg")("otherOf(uint256 x) returns (uint256)").using({})`return x;`; // other lens

    expect(() => buildIn({ other })).toThrow(`${at("// other lens")}`);
    expect(() => buildIn({ other })).toThrow(
      "other is scoped to @other/pkg, and this build's namespace is @acme/pkg: declare it with scoped('@acme/pkg')",
    );
  });

  it("finds a package-specifier contract() in node_modules, and lets a namespaced build take it unscoped", () => {
    const dir = path.resolve("test/solidity/node_modules/@acme/sol");
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(
      path.join(dir, "IThing.sol"),
      "// SPDX-License-Identifier: UNLICENSED\npragma solidity ^0.8.24;\ninterface IThing { function size() external view returns (uint256); }\n",
    );
    try {
      const IThing = contract("@acme/sol/IThing.sol");
      const sizeOf = view("sizeOf(address thing) returns (uint256)").using({})`return ${IThing}(thing).size();`;
      expect(buildIn({ sizeOf }).sizeOf).toMatchObject({ slots: [] });
    } finally {
      fs.rmSync(path.resolve("test/solidity/node_modules"), { recursive: true, force: true });
    }
  });

  it("answers a scoped lens only from its own package's registry, however alike the sources", async () => {
    const acme = answerIn(scoped("@acme/pkg"));
    const other = answerIn(scoped("@other/pkg"));
    const built = buildNamespace({ answerOf: acme }, `${OUT_DIR}-acme`, { namespace: "@acme/pkg" });
    buildNamespace({ answerOf: other }, `${OUT_DIR}-other`, { namespace: "@other/pkg" });
    const [acmeLenses, otherLenses] = [await registryOf(`${OUT_DIR}-acme`), await registryOf(`${OUT_DIR}-other`)];

    expect(built.answerOf).toMatchObject({ namespace: "@acme/pkg" });
    expect(Object.values(acmeLenses)).toEqual([built.answerOf]);
    expect(fs.readFileSync(`${OUT_DIR}-acme/lenses.js`, "utf8")).toContain("// Namespaces: @acme/pkg.");
    // The same Solidity, so the same code, address, label and cache blob: only the registry entry differs.
    expect(Object.values(otherLenses)[0]!.bytecode).toBe(built.answerOf.bytecode);

    const request = vi
      .fn()
      .mockResolvedValue(encodeAbiParameters([{ type: "uint256[]" }, { type: "uint256[]" }], [[43n], []]));
    const client = createPublicClient({ transport: custom({ request }) }).extend(
      withLenses(acmeLenses),
    ) as unknown as LensRegistryClient;
    expect(await acme(client, { args: [1n] })).toEqual({ results: [43n], skipped: [] });
    await expect(other(client, { args: [1n] })).rejects.toThrow(
      /^@other\/pkg lens answerOf\(…\)@0x[0-9a-f]{32} isn't in this client's lenses: add @other\/pkg's lens registry with withLenses\(\.\.\.\)$/,
    );
  });
});

describe("contracts", () => {
  const file = "test/solidity/fixtures/author/src/contracts/MockVault.sol";
  const artifacts = {
    ...buildNamespace({ MockVault, IVault }, `${OUT_DIR}-contracts`),
    ...buildNamespace(
      {
        ViaUrl: contract(
          pathToFileURL(path.resolve("test/solidity/fixtures/author/src/contracts/IVault.sol")).href,
          "IVault",
        ),
      },
      `${OUT_DIR}-contracts-url`,
    ),
  };

  it("emits each exported contract's ABI as solc does, with its bytecode, typed as const", () => {
    const solc: { compile(input: string, callbacks: object): string } = createRequire(import.meta.url)("solc");
    const input = {
      language: "Solidity",
      sources: { [path.resolve(file)]: { content: fs.readFileSync(file, "utf8") } },
      settings: { outputSelection: { "*": { MockVault: ["abi"] } } },
    };
    const output = JSON.parse(
      solc.compile(JSON.stringify(input), { import: (unit: string) => ({ contents: fs.readFileSync(unit, "utf8") }) }),
    );

    expect(artifacts.MockVault.abi).toEqual(output.contracts[path.resolve(file)].MockVault.abi);
    expect([artifacts.MockVault.bytecode, artifacts.MockVault.deployedBytecode]).toEqual([
      expect.stringMatching(/^0x60/),
      expect.stringMatching(/^0x60/),
    ]);
    expect(artifacts.ViaUrl).toEqual(artifacts.IVault);
    expect(fs.readFileSync(`${OUT_DIR}-contracts/index.d.ts`, "utf8")).toContain(
      'export declare const IVault: { readonly abi: readonly [{ readonly "inputs": readonly []; readonly "name": "adapters";',
    );
    expect(fs.readFileSync(`${OUT_DIR}-contracts/index.js`, "utf8")).toMatch(
      /^export const MockVault = \{"abi":\[.*\],"bytecode":"0x.*","deployedBytecode":"0x.*"\};$/m,
    );
  });

  it.each([
    [
      "a contract the file doesn't declare",
      { Missing: contract("./fixtures/author/src/contracts/IVault.sol", "Nope") },
      /IVault\.sol has no contract named Nope/,
    ],
    [
      "a file that isn't there",
      { Missing: contract("./fixtures/author/src/contracts/Nope.sol") },
      "Missing: cannot read test/solidity/fixtures/author/src/contracts/Nope.sol",
    ],
  ])("refuses %s", (_, lenses, message) => {
    expect(() => buildNamespace(lenses, `${OUT_DIR}-contracts-refused`)).toThrow(message);
  });

  it("refuses a public library call, which would need linking, naming the library and the export", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-link-"));
    fs.writeFileSync(
      path.join(dir, "PublicLib.sol"),
      "// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\nlibrary PublicLib { function twice(uint256 x) public pure returns (uint256) { return 2 * x; } }\n",
    );
    fs.writeFileSync(
      path.join(dir, "UsesLib.sol"),
      '// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\nimport {PublicLib} from "./PublicLib.sol";\ncontract UsesLib { function f(uint256 x) external pure returns (uint256) { return PublicLib.twice(x); } }\n',
    );
    const PublicLib = contract(path.join(dir, "PublicLib.sol"));
    const linked = view("linkedOf(uint256 x) returns (uint256)").using({})`return ${PublicLib}.twice(x);`;
    const options = { cacheDir: path.join(dir, "cache") };

    expect(() => buildNamespace({ linked }, path.join(dir, "out"), options)).toThrow(
      "linked: its bytecode calls library PublicLib, which buildLenses doesn't link; make the library's functions internal",
    );
    expect(() =>
      buildNamespace({ UsesLib: contract(path.join(dir, "UsesLib.sol")) }, path.join(dir, "out"), options),
    ).toThrow(
      "UsesLib: its bytecode calls library PublicLib, which buildLenses doesn't link; make the library's functions internal",
    );
  });
});

describe("cache", () => {
  it("doesn't load solc when every unit is cached", () => {
    const outDir = `${OUT_DIR}-warm`;
    const cacheDir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-warm-"));
    buildNamespace({ sharesOf: shares, answer }, outDir, { cacheDir });
    const load = vi.spyOn(toolchain, "loadOnce");
    try {
      buildNamespace({ sharesOf: shares, answer }, outDir, { cacheDir });
      expect(load).not.toHaveBeenCalled();
      buildNamespace({ sharesOf: shares, answer: stringLens("answerOf(uint256 x)", {}, "return x + 44;") }, outDir, {
        cacheDir,
      });
      expect(load).toHaveBeenCalledOnce();
    } finally {
      load.mockRestore();
    }
  });

  const solc: { compile(input: string, callbacks: object): string } = createRequire(import.meta.url)("solc");

  it("resolves bare imports from node_modules, packages' exports or not, and caches by those files", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-packages-"));
    const write = (file: string, text: string) => {
      fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
      fs.writeFileSync(path.join(dir, file), text);
    };
    const header = "// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\n";
    const three = (value: string) =>
      `${header}library Three { function three() internal pure returns (uint256) { return ${value}; } }\n`;
    write("node_modules/plain-pkg/package.json", '{ "name": "plain-pkg" }');
    write(
      "node_modules/plain-pkg/src/One.sol",
      `${header}library One { function one() internal pure returns (uint256) { return 1; } }\n`,
    );
    // Its exports hide the .sol files, so only the walk up node_modules finds them.
    write("node_modules/@scope/hidden/package.json", '{ "name": "@scope/hidden", "exports": { ".": "./index.js" } }');
    write("node_modules/@scope/hidden/src/Three.sol", three("3"));
    write(
      "node_modules/@scope/hidden/src/Two.sol",
      `${header}import {Three} from "./Three.sol";\nlibrary Two { function two() internal pure returns (uint256) { return Three.three() - 1; } }\n`,
    );
    write(
      "contracts/Uses.sol",
      `${header}import {One} from "plain-pkg/src/One.sol";\nimport {Two} from "@scope/hidden/src/Two.sol";\nlibrary Uses { function sum() internal pure returns (uint256) { return One.one() + Two.two(); } }\ncontract Exported { function sum() external pure returns (uint256) { return Uses.sum(); } }\n`,
    );
    const Uses = contract(path.join(dir, "contracts/Uses.sol"));
    const sumOf = view("sumOf(uint256 x) returns (uint256)").using({})`return ${Uses}.sum() + x;`;
    const build = () =>
      buildNamespace(
        { sumOf, Exported: contract(path.join(dir, "contracts/Uses.sol"), "Exported") },
        path.join(dir, "out"),
        {
          cacheDir: path.join(dir, "cache"),
        },
      );

    const before = build();
    expect(before.sumOf.slots).toEqual([]);
    expect(before.Exported.abi).toMatchObject([{ name: "sum" }]);
    write("node_modules/@scope/hidden/src/Three.sol", three("4"));
    const after = build();
    expect(after.sumOf.bytecode).not.toBe(before.sumOf.bytecode);
    expect(after.Exported.bytecode).not.toBe(before.Exported.bytecode);
    write("node_modules/@scope/hidden/src/Three.sol", three("nope"));
    expect(build).toThrow(
      new RegExp(
        `${path.relative(process.cwd(), path.join(dir, "node_modules/@scope/hidden/src/Three.sol")).replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}:3:\\d+: DeclarationError: Undeclared identifier`,
      ),
    );
  });

  it("resolves each bare import from the file importing it, so a package's own dependency wins", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-nested-"));
    const write = (file: string, text: string) => {
      fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
      fs.writeFileSync(path.join(dir, file), text);
    };
    const header = "// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\n";
    // The app installs math@2, with two(); lib depends on math@1, with one(), under its own node_modules.
    write("node_modules/math/package.json", '{ "name": "math", "version": "2.0.0" }');
    write(
      "node_modules/math/src/Math.sol",
      `${header}library Math { function two() internal pure returns (uint256) { return 2; } }\n`,
    );
    write("node_modules/lib/package.json", '{ "name": "lib" }');
    write("node_modules/lib/node_modules/math/package.json", '{ "name": "math", "version": "1.0.0" }');
    write(
      "node_modules/lib/node_modules/math/src/Math.sol",
      `${header}library Math { function one() internal pure returns (uint256) { return 1; } }\n`,
    );
    write(
      "node_modules/lib/src/Lib.sol",
      `${header}import {Math} from "math/src/Math.sol";\nlibrary Lib { function one() internal pure returns (uint256) { return Math.one(); } }\n`,
    );
    write(
      "contracts/Uses.sol",
      `${header}import {Lib} from "lib/src/Lib.sol";\nimport {Math} from "math/src/Math.sol";\nlibrary Uses { function both() internal pure returns (uint256) { return Lib.one() * 10 + Math.two(); } }\n`,
    );
    const Uses = contract(path.join(dir, "contracts/Uses.sol"));
    const bothOf = view("bothOf(uint256 x) returns (uint256)").using({})`return ${Uses}.both() + x;`;

    // Lib.one() exists only in math@1, and Math.two() only in math@2: it compiles only if each import lands right.
    expect(
      buildNamespace({ bothOf }, path.join(dir, "out"), { cacheDir: path.join(dir, "cache") }).bothOf.slots,
    ).toEqual([]);
  });

  it("rebuilds what a package's symlink switch reaches, though the old target stays on disk", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-switch-"));
    const write = (file: string, text: string) => {
      fs.mkdirSync(path.dirname(path.join(dir, file)), { recursive: true });
      fs.writeFileSync(path.join(dir, file), text);
    };
    const header = "// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\n";
    for (const [version, n] of [
      ["1", 2],
      ["2", 3],
    ] as const) {
      write(`store/math-${version}/package.json`, '{ "name": "math" }');
      write(
        `store/math-${version}/src/Math.sol`,
        `${header}uint256 constant N = ${n};\nlibrary Math { function value() internal pure returns (uint256) { return ${version}; } }\n`,
      );
    }
    fs.mkdirSync(path.join(dir, "node_modules"));
    fs.symlinkSync(path.join(dir, "store/math-1"), path.join(dir, "node_modules/math"));
    write(
      "contracts/Uses.sol",
      `${header}import {Math, N} from "math/src/Math.sol";\nstruct Pair { uint256[N] values; }\nlibrary Uses { function value() internal pure returns (uint256) { return Math.value(); } }\n`,
    );
    const Uses = contract(path.join(dir, "contracts/Uses.sol"));
    const lenses = (n: number) => ({
      valueOf: view("valueOf(uint256 x) returns (uint256)").using({})`return ${Uses}.value() + x;`,
      pairOf: stringLens(
        "pairOf(uint256 x) returns (Pair)",
        { Pair: struct(`Pair { uint256[${n}] values; }`).from(Uses) },
        "Pair memory p; return p;",
      ),
    });
    const options = { cacheDir: path.join(dir, "cache") };
    const before = buildNamespace(lenses(2), path.join(dir, "out"), options);

    fs.rmSync(path.join(dir, "node_modules/math"));
    fs.symlinkSync(path.join(dir, "store/math-2"), path.join(dir, "node_modules/math"));

    expect(() => buildNamespace(lenses(2), path.join(dir, "out"), { ...options, check: true })).toThrow(
      /pairOf: struct Pair \{ uint256\[2\] values; \} differs from struct Pair \{ uint256\[3\] values; \}/,
    );
    expect(buildNamespace(lenses(3), path.join(dir, "out"), options).valueOf.bytecode).not.toBe(
      before.valueOf.bytecode,
    );
  });

  it("compiles every miss in one pass, and only the units an edit reaches", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "lens-units-"));
    const shared = (one: number) =>
      `// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\nlibrary Shared { function one() internal pure returns (uint256) { return ${one}; } }\n`;
    fs.writeFileSync(path.join(dir, "Shared.sol"), shared(1));
    fs.writeFileSync(
      path.join(dir, "User.sol"),
      '// SPDX-License-Identifier: MIT\npragma solidity ^0.8.24;\nimport {Shared} from "./Shared.sol";\nlibrary User { function f(uint256 x) internal pure returns (uint256) { return x + Shared.one(); } }\n',
    );
    const User = contract(path.join(dir, "User.sol"));
    const viaUser = view("viaOf(uint256 x) returns (uint256)").using({})`return ${User}.f(x);`;
    const build = (plain: string) =>
      buildNamespace(
        { viaUser, plain: stringLens("plainOf(uint256 x)", {}, plain), IVault: Vault },
        path.join(dir, "out"),
        {
          cacheDir: path.join(dir, "cache"),
        },
      );
    const compile = solc.compile.bind(solc);
    const passes: string[][] = [];
    const spy = vi.spyOn(solc, "compile").mockImplementation((input, callbacks) => {
      passes.push(Object.keys(JSON.parse(input).sources).map((file) => path.basename(file)));
      return compile(input, callbacks);
    });
    try {
      const cold = build("return x;");
      const warm = build("return x;");
      build("return x + 1;");
      fs.writeFileSync(path.join(dir, "Shared.sol"), shared(2));
      build("return x + 1;");

      expect(passes).toEqual([["viaUser.sol", "plain.sol", "IVault.sol"], ["plain.sol"], ["viaUser.sol"]]);
      expect(warm).toEqual(cold);
      // A unit compiled alone gives the bytecode it gives in a batch.
      expect(
        buildNamespace({ plain: stringLens("plainOf(uint256 x)", {}, "return x;") }, path.join(dir, "alone"), {
          cacheDir: path.join(dir, "alone-cache"),
        }).plain,
      ).toEqual(cold.plain);
    } finally {
      spy.mockRestore();
    }
  });
});

describe("check", () => {
  const outDir = `${OUT_DIR}-check`;
  const report = (...lines: string[]) =>
    [`the lenses in ${outDir} are out of date; build them again:`, ...lines.map((line) => `  ${line}`)].join("\n");

  it("passes on an unchanged tree from any working directory, and names stale and missing files without writing", () => {
    fs.rmSync(outDir, { recursive: true, force: true });
    buildNamespace({ sharesOf: shares, answer }, outDir);
    const cwd = process.cwd();
    try {
      process.chdir("test");
      expect(() => buildNamespace({ sharesOf: shares, answer }, `../${outDir}`, { check: true })).not.toThrow();
    } finally {
      process.chdir(cwd);
    }
    fs.rmSync(`${outDir}/sharesOf.json`);

    expect(() =>
      buildNamespace({ sharesOf: shares, answer: stringLens("answerOf(uint256 x)", {}, "return x + 43;") }, outDir, {
        check: true,
      }),
    ).toThrow(
      report(
        `stale: ${outDir}/answer.sol`,
        `missing: ${outDir}/sharesOf.json`,
        `stale: ${outDir}/answer.json`,
        `stale: ${outDir}/lenses.js`,
      ),
    );
    expect(fs.readFileSync(`${outDir}/answer.sol`, "utf8")).toContain("return x + 42;");
    expect(fs.existsSync(`${outDir}/sharesOf.json`)).toBe(false);
  });

  it("reports every lens stale when solc's version changes", () => {
    buildNamespace({ sharesOf: shares, answer }, outDir);
    const version = vi.spyOn(toolchain, "version").mockReturnValue("0.8.99");
    try {
      expect(() => buildNamespace({ sharesOf: shares, answer }, outDir, { check: true })).toThrow(
        report(`stale: ${outDir}/sharesOf.sol`, `stale: ${outDir}/answer.sol`),
      );
    } finally {
      version.mockRestore();
    }
  });

  it("cleans up only the files the last build wrote", () => {
    const check = (lenses: Parameters<typeof buildNamespace>[0]) => {
      try {
        buildNamespace(lenses, outDir, { check: true });
        return "";
      } catch (error) {
        return (error as Error).message;
      }
    };
    const files = () =>
      fs
        .readdirSync(outDir)
        .filter((file) => file.startsWith("Bump"))
        .sort();

    // A removed contract wrote only its .json: a hand-made .sol of the same name stays.
    fs.rmSync(outDir, { recursive: true, force: true });
    buildNamespace({ sharesOf: shares, Bump: Vault }, outDir);
    fs.writeFileSync(`${outDir}/Bump.sol`, "// hand-made\n");
    expect(check({ sharesOf: shares })).toContain(`extra: ${outDir}/Bump.json`);
    expect(check({ sharesOf: shares })).not.toContain(`${outDir}/Bump.sol`);
    buildNamespace({ sharesOf: shares }, outDir);
    expect(files()).toEqual(["Bump.sol"]);

    // A lens that becomes a contract leaves its .sol behind, which goes.
    fs.rmSync(outDir, { recursive: true, force: true });
    buildNamespace({ sharesOf: shares, Bump: answer }, outDir);
    expect(check({ sharesOf: shares, Bump: Vault })).toContain(`extra: ${outDir}/Bump.sol`);
    buildNamespace({ sharesOf: shares, Bump: Vault }, outDir);
    expect(files()).toEqual(["Bump.json"]);

    // A contract that becomes a lens writes both, and both go with it.
    buildNamespace({ sharesOf: shares, Bump: answer }, outDir);
    expect(files()).toEqual(["Bump.json", "Bump.sol"]);
    buildNamespace({ sharesOf: shares }, outDir);
    expect(files()).toEqual([]);
  });

  it("removes the files of a removed lens, and check mode names them", () => {
    fs.rmSync(outDir, { recursive: true, force: true });
    buildNamespace({ sharesOf: shares, answer }, outDir);
    fs.writeFileSync(`${outDir}/notes.json`, "{}");

    expect(() => buildNamespace({ sharesOf: shares }, outDir, { check: true })).toThrow(
      report(
        `stale: ${outDir}/lenses.js`,
        `stale: ${outDir}/index.js`,
        `extra: ${outDir}/answer.sol`,
        `extra: ${outDir}/answer.json`,
      ),
    );
    buildNamespace({ sharesOf: shares }, outDir);

    expect(fs.readdirSync(outDir).sort()).toEqual([
      "index.d.ts",
      "index.js",
      "lenses.d.ts",
      "lenses.js",
      "notes.json",
      "sharesOf.json",
      "sharesOf.sol",
    ]);
    expect(() => buildNamespace({ sharesOf: shares }, outDir, { check: true })).not.toThrow();
  });
});

it("lets an export be named like what the generated modules import", async () => {
  const outDir = `${OUT_DIR}-imports`;
  buildNamespace({ LensRegistry: answer, lenses: answer, Hex: Vault }, outDir);

  // Loaded by Node itself: vitest's module transform would hide a clashing import.
  const keys = execFileSync(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `console.log(Object.keys(await import(${JSON.stringify(pathToFileURL(path.resolve(outDir, "index.js")).href)})).sort().join())`,
    ],
    { encoding: "utf8", stdio: "pipe" },
  );
  expect(keys.trim()).toBe("Hex");
  // Type-checks the generated declarations themselves, against the built package, in one compiler run.
  execFileSync(TSC, [
    "--ignoreConfig",
    "--noEmit",
    "--strict",
    "--module",
    "nodenext",
    "--types",
    "node",
    path.resolve(outDir, "index.d.ts"),
    path.resolve(outDir, "lenses.d.ts"),
  ]);
}, 30_000);

it("compiles for the EVM version asked, keyed in the cache", () => {
  const cancun = buildNamespace({ sharesOf: shares }, `${OUT_DIR}-cancun`).sharesOf.bytecode;
  const paris = buildNamespace({ sharesOf: shares }, `${OUT_DIR}-paris`, { evmVersion: "paris" }).sharesOf.bytecode;

  expect(paris).not.toBe(cancun);
  expect(buildNamespace({ sharesOf: shares }, `${OUT_DIR}-cancun`, { evmVersion: "cancun" }).sharesOf.bytecode).toBe(
    cancun,
  );
});
