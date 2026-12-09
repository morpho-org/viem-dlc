/** The Solidity the build emits, and how it refuses what it cannot build. */
import fs from "node:fs";
import { createRequire } from "node:module";
import os from "node:os";
import path from "node:path";

import type { Abi } from "viem";
import { describe, expect, it, vi } from "vitest";

import { toolchain } from "../../src/solidity/build/compile.js";
import { buildLenses } from "../../src/solidity/build/index.js";
import {
  address,
  bool,
  type ContractSource,
  contract,
  type Descriptor,
  type LensSource,
  type Struct,
  struct,
  uint256,
  view,
} from "../../src/solidity/index.js";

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
} from "./fixtures/author/src/lenses.ts";
import { tokenAbi, vaultAbi } from "./fixtures/author/src/vault.ts";

const OUT = "test/solidity/.generated/emit";
const solidity = (name: string) => fs.readFileSync(`${OUT}/${name}.sol`, "utf8");
const Position = struct("Position", { shares: uint256, assets: uint256 });

/** A lens whose body is a string, for lenses the tests only build or refuse. */
const lens = (
  signature: string,
  using: Readonly<Record<string, Abi | LensSource | Struct | ContractSource>>,
  body = "return 0;",
  output: Descriptor = uint256,
) =>
  view(signature as "f(uint256 x)", output).using(using)(
    Object.assign([body], { raw: [body] }) as unknown as TemplateStringsArray,
  );

const answer = lens("answerOf(uint256 x)", {}, "return x + 42;");

describe("emitted source", () => {
  const artifacts = buildLenses(
    {
      positionOf,
      splitOf,
      balancesOf,
      legsOf,
      adaptersOf,
      timelockOf,
      shared: lens(
        "sharedOf(address owner)",
        { first: sharesOf, second: sharesOf },
        "return first(owner) + second(owner);",
      ),
      pair: lens(
        "pairOf(address owner)",
        { vault: vaultAbi, source: vaultAbi, here: sharesOf, there: sharesOf.using({ vault: "source" }) },
        "return here(owner) + there(owner);",
      ),
      inherited: lens("inheritedOf(address owner)", { sharesOf }, "return sharesOf(owner) * 2;"),
      ratio: lens(
        "ratioOf(address owner)",
        { vault: vaultAbi, token: tokenAbi },
        "return vault.balanceOf(owner) / token.balanceOf(owner);",
      ),
      ordered: lens(
        "orderedOf(address owner)",
        { vault: vaultAbi },
        "return Ordered({ z: vault.balanceOf(owner), a: owner, m: true });",
        struct("Ordered", { z: uint256, a: address, m: bool }),
      ),
      answer,
      // An export, its contract and its entry point can share a name, and authors can use names like generated ones.
      balanceOf: lens("balanceOf(address owner)", { vault: vaultAbi }, "return vault.balanceOf(owner);"),
      Position: lens(
        "positionOf(address slot0)",
        { I0: vaultAbi, Lens: vaultAbi },
        "uint256 shares = I0.balanceOf(slot0); return Position(shares, Lens.convertToAssets(shares));",
        Position,
      ),
    },
    OUT,
  );

  it("builds every lens, merging slots by name into constructor arguments in alphabetical order", () => {
    expect(Object.fromEntries(Object.entries(artifacts).map(([name, { slots }]) => [name, slots]))).toEqual({
      positionOf: ["vault"],
      splitOf: ["source", "vault"],
      balancesOf: ["vault"],
      legsOf: ["vault"],
      adaptersOf: [],
      timelockOf: [],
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
    ["positionOf", "constructor($I0 vault) {", ["interface $I0"]],
    ["splitOf", "constructor($I0 source, $I0 vault) {", ["interface $I0"]],
    ["ratio", "constructor($I0 token, $I1 vault) {", ["interface $I0", "interface $I1"]],
    ["answer", "constructor() {", null],
  ])("declares %s's constructor and one interface per distinct ABI", (name, signature, interfaces) => {
    expect(solidity(name)).toContain(signature);
    expect(solidity(name).match(/^interface \S+/gm)).toEqual(interfaces);
  });

  const helper = (name: string, slot: string, output = "uint256") =>
    `function ${name}(address owner) internal view returns (${output}) {\n    $I0 vault = slot$${slot};`;
  it.each([
    ["splitOf", [helper("sharesOf$", "source"), helper("splitOf$", "vault", "Position memory")]],
    ["pair", [helper("sharesOf$", "vault"), helper("sharesOf$1", "source")]],
    ["shared", ["first = sharesOf$;", "second = sharesOf$;"]],
    ["inherited", [`${helper("sharesOf$", "vault")}\n    return vault.balanceOf(owner);`]],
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
    ["timelockOf", ["    return IVault(vault).timelock(IVault.submitCap.selector);"]],
  ])("binds each helper in %s to the root's slots, once per lens and binding", (name, snippets) => {
    for (const snippet of snippets) expect(solidity(name)).toContain(snippet);
    if (name === "shared") expect(solidity(name)).not.toContain("sharesOf$1");
  });

  it("copies each body verbatim, before one external function, with interfaces naming tuples", () => {
    const text = solidity("positionOf");
    expect(text).toContain(
      "    $I0 vault = slot$vault;\n    function (address) internal view returns (uint256) sharesOf = sharesOf$;\n    uint256 shares = sharesOf(owner);\n    return Position({ shares: shares, assets: vault.convertToAssets(shares) });\n  \n  }",
    );
    expect(text.slice(text.indexOf("contract $Lens")).split(" external ")).toHaveLength(2);
    expect(text).toContain("  struct MarketConfig { uint184 cap; bool enabled; uint64 removableAt; }\n");
    expect(text).toContain("  struct Tuple { uint192 value; uint64 validAt; }\n");
    // A slot's interface declares every function, so a body can take a setter's selector.
    expect(text).toContain("  function submitCap(Tuple_1 calldata, uint256) external;\n");
    expect(artifacts.positionOf.abi.filter((item) => item.type === "function")).toMatchObject([
      { name: "positionOf", stateMutability: "view", inputs: [{ name: "owner", type: "address" }] },
    ]);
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

  it("emits a typed module for #lenses", () => {
    const declarations = fs.readFileSync(`${OUT}/index.d.ts`, "utf8");
    expect(declarations).toContain(
      'export declare const splitOf: Lens<Scalar<"address">, Struct<"Position", { "shares": Scalar<"uint256">; "assets": Scalar<"uint256"> }>, "source" | "vault">;',
    );
    expect(declarations).toContain(
      'export declare const balancesOf: Lens<Struct<"Key", { "id": Scalar<"bytes32">; "user": Scalar<"address"> }>, Struct<"Balances", { "total": Scalar<"uint256">; "legs": ArrayOf<Struct<"Leg", { "token": Scalar<"address">; "amount": Scalar<"uint256"> }>> }>, "vault">;',
    );
    expect(solidity("balancesOf")).toContain(
      "  struct Key { bytes32 id; address user; }\n  struct Leg { address token; uint256 amount; }\n  struct Balances { uint256 total; Leg[] legs; }\n",
    );
    expect(solidity("balancesOf")).toContain(
      "  function balancesOf(Key memory key) external view returns (Balances memory) {",
    );
    expect(declarations).toContain('export declare const answer: Lens<Scalar<"uint256">, Scalar<"uint256">, never>;');
    expect(fs.readFileSync(`${OUT}/index.js`, "utf8")).toMatch(/^export const splitOf = compiled\(\{"abi":.*\}\);$/m);
    expect(JSON.parse(fs.readFileSync(`${OUT}/splitOf.json`, "utf8"))).toEqual(artifacts.splitOf);
  });
});

describe("what builds and what doesn't", () => {
  const build = <const lenses extends Parameters<typeof buildLenses>[0]>(lenses: lenses) =>
    buildLenses(lenses, `${OUT}-refused`);
  /** Reverses the key order of every object, at every level. */
  const permute = (value: unknown): unknown =>
    Array.isArray(value)
      ? value.map(permute)
      : typeof value === "object" && value !== null
        ? Object.fromEntries(
            Object.entries(value)
              .reverse()
              .map(([key, field]) => [key, permute(field)]),
          )
        : value;
  const permuted = permute(vaultAbi) as typeof vaultAbi;

  it("permutes key order at every level, for the merge below", () => {
    const market = permuted.find((item) => item.type === "function" && item.name === "market");
    expect([Object.keys(market!)[0], Object.keys(market!.outputs[0].components[0])[0]]).toEqual([
      "outputs",
      "components",
    ]);
  });

  it.each([
    [
      "ABIs that differ only in key order",
      { vault: permuted, sharesOf },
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
      { vault: vaultAbi, sharesOf: sharesOf.using({ vault: "source" }) },
      "return sharesOf(owner) + vault.balanceOf(owner);",
      ["source", "vault"],
    ],
    [
      "a rename to undefined, which keeps the slot",
      { vault: vaultAbi, sharesOf: sharesOf.using({ vault: undefined }) },
      "return sharesOf(owner);",
      ["vault"],
    ],
    ["a body ending in a // comment", {}, "return 7; // default", []],
  ])("builds %s", (_, using, body, slots) => {
    expect(build({ built: lens("builtOf(address owner)", using, body) }).built.slots).toEqual(slots);
  });

  it("composes chained renames like a single one", () => {
    const body = "return sharesOf(owner) + vault.balanceOf(owner);";
    const { single, chained } = build({
      single: lens(
        "renamedOf(address owner)",
        { vault: vaultAbi, sharesOf: sharesOf.using({ vault: "source" }) },
        body,
      ),
      chained: lens(
        "renamedOf(address owner)",
        { vault: vaultAbi, sharesOf: sharesOf.using({ vault: "x" }).using({ x: "source" }) },
        body,
      ),
    });

    expect(chained).toEqual({ ...single, slots: ["source", "vault"] });
  });

  const cyclic: Record<string, LensSource> = {};
  const loop = lens("loopOf(address owner)", cyclic, "return again(owner);");
  cyclic.again = loop;

  it.each([
    ["a cycle", { loop }, "loop: the lenses form a cycle: loop → again"],
    [
      "one struct name with two layouts",
      { conflict: lens("conflictOf(address owner)", { positionOf }, "", struct("Position", { shares: uint256 })) },
      "conflict: struct Position has two layouts: struct Position { uint256 shares; uint256 assets; } and struct Position { uint256 shares; }",
    ],
    [
      "a parent and child slot with different ABIs",
      { mixed: lens("mixedOf(address owner)", { vault: tokenAbi, sharesOf }) },
      "mixed: slot vault has two different ABIs in mixedOf(address owner)",
    ],
    [
      "a slot that is a contract in one lens and an ABI in another",
      { typed: lens("typedOf(address owner)", { vault: vaultAbi, legsOf }) },
      "typed: slot vault has two different ABIs in typedOf(address owner)",
    ],
    [
      "two contracts of one name from different files",
      {
        twins: lens("twinsOf(address owner)", {
          vault: IVault,
          other: contract("./fixtures/author/src/contracts/MetadataLib.sol", "IVault"),
        }),
      },
      "twins: two contracts named IVault: test/solidity/fixtures/author/src/contracts/IVault.sol and test/solidity/fixtures/author/src/contracts/MetadataLib.sol",
    ],
    [
      "two children's slots with different ABIs",
      {
        siblings: lens("siblingsOf(address owner)", {
          sharesOf,
          tokens: lens("tokensOf(address owner)", { vault: tokenAbi }),
        }),
      },
      "siblings: slot vault has two different ABIs in siblingsOf(address owner)",
    ],
    [
      "a renamed slot whose ABI differs from the parent's",
      {
        conflicting: lens("conflictingOf(address owner)", {
          source: tokenAbi,
          sharesOf: sharesOf.using({ vault: "source" }),
        }),
      },
      "conflicting: slot source has two different ABIs in conflictingOf(address owner)",
    ],
    [
      "a rename of a slot the child doesn't have",
      {
        unknown: lens("unknownOf(address owner)", {
          vault: vaultAbi,
          // @ts-expect-error sharesOf has no slot named nope
          sharesOf: sharesOf.using({ nope: "vault" }),
        }),
      },
      "unknown: sharesOf.using({ nope: 'vault' }) in unknownOf(address owner) renames a slot sharesOf(address owner) doesn't have",
    ],
    [
      "a .using value that is neither an ABI nor a lens",
      {
        captured: lens("capturedOf(address owner)", {
          // @ts-expect-error .using takes ABIs and source lenses
          other: { address: "0x01", abi: vaultAbi },
        }),
      },
      "captured: .using({ other }) in capturedOf(address owner) is neither an ABI, a contract nor a source lens.",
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

  it("maps a solc error inside a body to the author file and line", () => {
    const broken = view("brokenOf(address owner)", uint256).using({ vault: vaultAbi })`
      uint256 shares = vault.balanceOf(owner);
      return vault.convertToAsset(shares);
    `;
    const source = fs.readFileSync("test/solidity/emit.test.ts", "utf8").split("\n");
    const line = source.findIndex((text) => text.includes("vault.convertToAsset(shares)")) + 1;
    const column = source[line - 1]!.indexOf("vault.convertToAsset") + 1;

    expect(() => build({ broken })).toThrow(
      `broken: solc rejected the lens\n  test/solidity/emit.test.ts:${line}:${column}: TypeError: Member "convertToAsset" not found`,
    );
    expect(fs.readFileSync(`${OUT}-refused/broken.sol`, "utf8")).toContain("vault.convertToAsset(shares)");
  });

  it("maps a solc error after a substitution to the author file and line", () => {
    const afterIVault = view("afterOf(address vault)", uint256).using({})`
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
    ["a struct name with $", () => struct("$Lens", { x: uint256 }), /not a Solidity identifier/],
    ["a function name with $", () => view("f$(uint256 x)", uint256), /exactly one named input/],
    ["an input name with $", () => view("f(uint256 $x)", uint256), /exactly one named input/],
    // @ts-expect-error a lens has exactly one input
    ["two inputs", () => view("f(uint256 x, uint256 y)", uint256), /exactly one named input/],
    // @ts-expect-error the input is named
    ["an unnamed input", () => view("f(uint256)", uint256), /exactly one named input/],
    // @ts-expect-error a lens input is of an elementary or array type
    ["a tuple input", () => view("f((uint256 a) x)", uint256), /exactly one named input/],
    [
      "a struct the signature names but .using doesn't hold",
      () => lens("f(Key key)", {}),
      "f(Key key): Key is neither elementary nor a struct in .using",
    ],
    [
      "a struct under another name in .using",
      () => lens("f(uint256 x)", { Other: Position }),
      "f(uint256 x): .using({ Other }) names struct Position",
    ],
    [
      "a .using name with $",
      () => lens("f(uint256 x)", { $I0: answer }),
      /\.using\(\{ \$I0 \}\) is not a name without \$/,
    ],
    [
      "a substitution that isn't a contract",
      // @ts-expect-error a substitution is a contract() value
      () => view("f(uint256 x)", uint256).using({})`return ${1};`,
      /a \$\{\} substitution is a contract\(\) value/,
    ],
    [
      "an ABI substitution",
      // @ts-expect-error a substitution is a contract() value, not an ABI
      () => view("f(uint256 x)", uint256).using({})`return ${vaultAbi}.submitCap.selector;`,
      /a \$\{\} substitution is a contract\(\) value/,
    ],
  ])("refuses %s where the lens is defined", (_, define, message) => {
    expect(define).toThrow(message);
  });
});

describe("contracts", () => {
  const file = "test/solidity/fixtures/author/src/contracts/MockVault.sol";
  const artifacts = buildLenses(
    {
      MockVault,
      IVault,
      ViaUrl: contract(new URL("./fixtures/author/src/contracts/IVault.sol", import.meta.url), "IVault"),
    },
    `${OUT}-contracts`,
  );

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
    expect(fs.readFileSync(`${OUT}-contracts/index.d.ts`, "utf8")).toContain(
      'export declare const IVault: { readonly abi: readonly [{ readonly "inputs": readonly []; readonly "name": "adapters";',
    );
    expect(fs.readFileSync(`${OUT}-contracts/index.js`, "utf8")).toMatch(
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
    expect(() => buildLenses(lenses, `${OUT}-contracts-refused`)).toThrow(message);
  });
});

describe("cache", () => {
  it("doesn't load solc when every unit is cached", () => {
    const out = `${OUT}-warm`;
    buildLenses({ sharesOf, answer }, out);
    const load = vi.spyOn(toolchain, "load");
    try {
      buildLenses({ sharesOf, answer }, out);
      expect(load).not.toHaveBeenCalled();
      buildLenses({ sharesOf, answer: lens("answerOf(uint256 x)", {}, "return x + 44;") }, out);
      expect(load).toHaveBeenCalledOnce();
    } finally {
      load.mockRestore();
    }
  });

  const solc: { compile(input: string, callbacks: object): string } = createRequire(import.meta.url)("solc");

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
    const viaUser = view("viaOf(uint256 x)", uint256).using({})`return ${User}.f(x);`;
    const build = (plain: string) =>
      buildLenses({ viaUser, plain: lens("plainOf(uint256 x)", {}, plain), IVault }, path.join(dir, "out"), {
        cacheDir: path.join(dir, "cache"),
      });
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
        buildLenses({ plain: lens("plainOf(uint256 x)", {}, "return x;") }, path.join(dir, "alone"), {
          cacheDir: path.join(dir, "alone-cache"),
        }).plain,
      ).toEqual(cold.plain);
    } finally {
      spy.mockRestore();
    }
  });
});

describe("check", () => {
  const out = `${OUT}-check`;
  const report = (...lines: string[]) =>
    [`the lenses in ${out} are out of date; build them again:`, ...lines.map((line) => `  ${line}`)].join("\n");

  it("passes on an unchanged tree from any working directory, and names stale and missing files without writing", () => {
    fs.rmSync(out, { recursive: true, force: true });
    buildLenses({ sharesOf, answer }, out);
    const cwd = process.cwd();
    try {
      process.chdir("test");
      expect(() => buildLenses({ sharesOf, answer }, `../${out}`, { check: true })).not.toThrow();
    } finally {
      process.chdir(cwd);
    }
    fs.rmSync(`${out}/sharesOf.json`);

    expect(() =>
      buildLenses({ sharesOf, answer: lens("answerOf(uint256 x)", {}, "return x + 43;") }, out, { check: true }),
    ).toThrow(
      report(
        `stale: ${out}/answer.sol`,
        `missing: ${out}/sharesOf.json`,
        `stale: ${out}/answer.json`,
        `stale: ${out}/index.js`,
      ),
    );
    expect(fs.readFileSync(`${out}/answer.sol`, "utf8")).toContain("return x + 42;");
    expect(fs.existsSync(`${out}/sharesOf.json`)).toBe(false);
  });

  it("reports every lens stale when solc's version changes", () => {
    buildLenses({ sharesOf, answer }, out);
    const version = vi.spyOn(toolchain, "version").mockReturnValue("0.8.99");
    try {
      expect(() => buildLenses({ sharesOf, answer }, out, { check: true })).toThrow(
        report(`stale: ${out}/sharesOf.sol`, `stale: ${out}/answer.sol`),
      );
    } finally {
      version.mockRestore();
    }
  });

  it("removes the files of a removed lens, and check mode names them", () => {
    fs.rmSync(out, { recursive: true, force: true });
    buildLenses({ sharesOf, answer }, out);
    fs.writeFileSync(`${out}/notes.json`, "{}");

    expect(() => buildLenses({ sharesOf }, out, { check: true })).toThrow(
      report(
        `stale: ${out}/index.js`,
        `stale: ${out}/index.d.ts`,
        `extra: ${out}/answer.sol`,
        `extra: ${out}/answer.json`,
      ),
    );
    buildLenses({ sharesOf }, out);

    expect(fs.readdirSync(out).sort()).toEqual([
      "index.d.ts",
      "index.js",
      "notes.json",
      "sharesOf.json",
      "sharesOf.sol",
    ]);
    expect(() => buildLenses({ sharesOf }, out, { check: true })).not.toThrow();
  });
});

it("compiles for the EVM version asked, keyed in the cache", () => {
  const cancun = buildLenses({ sharesOf }, `${OUT}-cancun`).sharesOf.bytecode;
  const paris = buildLenses({ sharesOf }, `${OUT}-paris`, { evmVersion: "paris" }).sharesOf.bytecode;

  expect(paris).not.toBe(cancun);
  expect(buildLenses({ sharesOf }, `${OUT}-cancun`, { evmVersion: "cancun" }).sharesOf.bytecode).toBe(cancun);
});
