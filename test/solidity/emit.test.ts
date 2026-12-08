/** The Solidity the build emits, and how it refuses what it cannot build. */
import fs from "node:fs";

import { describe, expect, it } from "vitest";

import { buildLenses } from "../../src/solidity/build/index.js";
import { address, bool, struct, uint256, view } from "../../src/solidity/index.js";

import { positionOf, sharesOf, splitOf } from "./fixtures/author/src/lenses.ts";
import { tokenAbi, vaultAbi } from "./fixtures/author/src/vault.ts";

const OUT = "test/solidity/.generated/emit";
const solidity = (name: string) => fs.readFileSync(`${OUT}/${name}.sol`, "utf8");
const count = (text: string, part: string) => text.split(part).length - 1;

const shared = view("sharedOf(address owner)", uint256).using({ first: sharesOf, second: sharesOf })`
    return first(owner) + second(owner);
  `;

const pair = view("pairOf(address owner)", uint256).using({
  vault: vaultAbi,
  source: vaultAbi,
  here: sharesOf,
  there: sharesOf.using({ vault: "source" }),
})`
    return here(owner) + there(owner);
  `;

/** Declares no slot of its own: its child's `vault` becomes its own. */
const inherited = view("inheritedOf(address owner)", uint256).using({ sharesOf })`
    return sharesOf(owner) * 2;
  `;

const ratio = view("ratioOf(address owner)", uint256).using({ vault: vaultAbi, token: tokenAbi })`
    return vault.balanceOf(owner) / token.balanceOf(owner);
  `;

const ordered = view("orderedOf(address owner)", struct("Ordered", { z: uint256, a: address, m: bool })).using({
  vault: vaultAbi,
})`
    return Ordered({ z: vault.balanceOf(owner), a: owner, m: true });
  `;

/** A lens with no slots. */
const answer = view("answerOf(uint256 x)", uint256).using({})`
    return x + 42;
  `;

const broken = view("brokenOf(address owner)", uint256).using({ vault: vaultAbi })`
    uint256 shares = vault.balanceOf(owner);
    return vault.convertToAsset(shares);
  `;

describe("emitted source", () => {
  const artifacts = buildLenses({ positionOf, splitOf, shared, pair, inherited, ratio, ordered, answer }, OUT);

  it("builds every exported lens", () => {
    expect(Object.keys(artifacts)).toEqual([
      "positionOf",
      "splitOf",
      "shared",
      "pair",
      "inherited",
      "ratio",
      "ordered",
      "answer",
    ]);
    expect(artifacts.answer!.slots).toEqual([]);
    expect(solidity("answer")).toContain("constructor() {");
  });

  it("merges a child's slot with the parent's of the same name, into one constructor argument", () => {
    expect(artifacts.positionOf!.slots).toEqual(["vault"]);
    expect(solidity("positionOf")).toContain("constructor($I0 vault) {");
    expect(artifacts.inherited!.slots).toEqual(["vault"]);
    expect(solidity("inherited")).toContain("    $I0 vault = slot$vault;\n    return vault.balanceOf(owner);");
  });

  it("binds a renamed child's slot to the parent's slot of the new name", () => {
    const text = solidity("splitOf");
    const [, child, parent] = text.split(/\n {2}\/\/ /);
    expect(child).toMatch(/^sharesOf\(address owner\)[\s\S]*\$I0 vault = slot\$source;/);
    expect(parent).toMatch(/^splitOf\(address owner\)[\s\S]*\$I0 vault = slot\$vault;/);
    expect(text).toContain("constructor($I0 source, $I0 vault) {");
    expect(artifacts.splitOf!.abi.find((item) => item.type === "constructor")).toMatchObject({
      inputs: [
        { type: "address", name: "source" },
        { type: "address", name: "vault" },
      ],
    });
  });

  it("emits one helper per lens and binding", () => {
    expect(count(solidity("shared"), "function sharesOf$(")).toBe(1);
    expect(solidity("shared")).toContain("first = sharesOf$;");
    expect(solidity("shared")).toContain("second = sharesOf$;");
    expect(solidity("pair")).toContain(
      "function sharesOf$(address owner) internal view returns (uint256) {\n    $I0 vault = slot$vault;",
    );
    expect(solidity("pair")).toContain(
      "function sharesOf$1(address owner) internal view returns (uint256) {\n    $I0 vault = slot$source;",
    );
  });

  it("declares one interface per distinct ABI", () => {
    expect(solidity("splitOf").match(/^interface \S+/gm)).toEqual(["interface $I0"]);
    expect(solidity("ratio").match(/^interface \S+/gm)).toEqual(["interface $I0", "interface $I1"]);
    expect(solidity("ratio")).toContain("constructor($I0 token, $I1 vault) {");
  });

  it("copies each body verbatim, before one external function", () => {
    const text = solidity("positionOf");
    expect(text).toContain(
      "    $I0 vault = slot$vault;\n    function (address) internal view returns (uint256) sharesOf = sharesOf$;\n    uint256 shares = sharesOf(owner);\n    return Position({ shares: shares, assets: vault.convertToAssets(shares) });\n  \n  }",
    );
    expect(count(text.slice(text.indexOf("contract $Lens")), " external ")).toBe(1);
    expect(artifacts.positionOf!.abi.filter((item) => item.type === "function")).toMatchObject([
      { name: "positionOf", stateMutability: "view", inputs: [{ name: "owner", type: "address" }] },
    ]);
  });

  it("returns a struct as one tuple with its fields in declaration order", () => {
    const [orderedOf] = artifacts.ordered!.abi.filter((item) => item.type === "function");
    expect(orderedOf).toMatchObject({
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
      'export declare const splitOf: Lens<"splitOf(address owner)", Struct<"Position", { "shares": Scalar<"uint256">; "assets": Scalar<"uint256"> }>, "source" | "vault">;',
    );
    expect(declarations).toContain(
      'export declare const answer: Lens<"answerOf(uint256 x)", Scalar<"uint256">, never>;',
    );
    expect(fs.readFileSync(`${OUT}/index.js`, "utf8")).toMatch(/^export const splitOf = compiled\(\{"abi":.*\}\);$/m);
    expect(JSON.parse(fs.readFileSync(`${OUT}/splitOf.json`, "utf8"))).toEqual(artifacts.splitOf);
  });
});

describe("refusals", () => {
  const build = (lenses: Record<string, unknown>) => () => buildLenses(lenses, `${OUT}-refused`);

  it("maps a solc error inside a body to the author file and line", () => {
    const source = fs.readFileSync("test/solidity/emit.test.ts", "utf8").split("\n");
    const line = source.findIndex((text) => text.includes("vault.convertToAsset(shares)")) + 1;
    const column = source[line - 1]!.indexOf("vault.convertToAsset") + 1;

    expect(build({ broken })).toThrow(
      `broken: solc rejected the lens\n  test/solidity/emit.test.ts:${line}:${column}: TypeError: Member "convertToAsset" not found`,
    );
    expect(fs.readFileSync(`${OUT}-refused/broken.sol`, "utf8")).toContain("vault.convertToAsset(shares)");
  });

  it("ends every body on its own line, so a trailing comment cannot swallow the brace", () => {
    const seven = view("sevenOf(uint256 x)", uint256).using({})`return 7; // default`;

    expect(build({ seven })().seven!.abi).toContainEqual(expect.objectContaining({ name: "sevenOf" }));
  });

  it("rejects cycles", () => {
    const using: Record<string, unknown> = {};
    const loop = view("loopOf(address owner)", uint256).using(using as never)`
      return again(owner);
    `;
    using.again = loop;

    expect(build({ loop })).toThrow("loop: the lenses form a cycle: loop → again");
  });

  it("rejects one struct name with two layouts", () => {
    const Position = struct("Position", { shares: uint256 });
    const conflict = view("conflictOf(address owner)", Position).using({ positionOf })`
        return Position(positionOf(owner).shares);
      `;

    expect(build({ conflict })).toThrow(
      "conflict: struct Position has two layouts: struct Position { uint256 shares; uint256 assets; } and struct Position { uint256 shares; }",
    );
  });

  it("merges a slot only when its ABIs are equal", () => {
    const tokenShares = view("tokenSharesOf(address owner)", uint256).using({ vault: tokenAbi })`
        return vault.balanceOf(owner);
      `;
    const mixed = view("mixedOf(address owner)", uint256).using({ vault: tokenAbi, sharesOf })`return sharesOf(owner);`;
    const siblings = view("siblingsOf(address owner)", uint256).using({
      sharesOf,
      tokenShares,
    })`return sharesOf(owner);`;
    const copy = view("copyOf(address owner)", uint256).using({
      vault: JSON.parse(JSON.stringify(vaultAbi)),
      sharesOf,
    })`
        return sharesOf(owner);
      `;

    expect(build({ mixed })).toThrow("mixed: slot vault has two different ABIs in mixedOf(address owner)");
    expect(build({ siblings })).toThrow("siblings: slot vault has two different ABIs in siblingsOf(address owner)");
    expect(build({ copy })().copy!.slots).toEqual(["vault"]);
  });

  it("merges ABIs that differ only in key order", () => {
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
    const market = permuted.find((item) => item.type === "function" && item.name === "market");
    expect(Object.keys(market!)[0]).toBe("outputs");
    expect(
      Object.keys((market as { outputs: readonly { components: readonly object[] }[] }).outputs[0]!.components[0]!)[0],
    ).toBe("components");
    const reordered = view("reorderedOf(address owner)", uint256).using({ vault: permuted, sharesOf })`
        return sharesOf(owner) + vault.balanceOf(owner);
      `;

    expect(build({ reordered })().reordered!.slots).toEqual(["vault"]);
  });

  it("gives a renamed child's slot the child's ABI, which must match the parent's", () => {
    const inheritedSource = view("inheritedSourceOf(address owner)", uint256).using({
      vault: vaultAbi,
      sharesOf: sharesOf.using({ vault: "source" }),
    })`return sharesOf(owner) + vault.balanceOf(owner);`;
    const conflicting = view("conflictingOf(address owner)", uint256).using({
      source: tokenAbi,
      sharesOf: sharesOf.using({ vault: "source" }),
    })`return sharesOf(owner) + source.balanceOf(owner);`;

    expect(build({ inheritedSource })().inheritedSource!.slots).toEqual(["source", "vault"]);
    expect(build({ conflicting })).toThrow(
      "conflicting: slot source has two different ABIs in conflictingOf(address owner)",
    );
  });

  it("refuses a rename of a slot the child doesn't have", () => {
    const unknown = view("unknownOf(address owner)", uint256).using({
      vault: vaultAbi,
      sharesOf: sharesOf.using({ nope: "vault" } as never),
    })`return sharesOf(owner);`;

    expect(build({ unknown })).toThrow(
      "unknown: sharesOf.using({ nope: 'vault' }) in unknownOf(address owner) renames a slot sharesOf(address owner) doesn't have",
    );
    expect(() => sharesOf.using({ vault: "a" }).using({ a: "b" } as never)).toThrow(
      "sharesOf(address owner): rename a lens's slots in one .using({ ... })",
    );
  });

  it("refuses exports that aren't lenses, naming each", () => {
    expect(build({ answer, Position: struct("Position", { x: uint256 }), version: 7 })).toThrow(
      "the lenses module exports lenses only, and these exports aren't: Position, version",
    );
  });

  it("names what .using cannot capture", () => {
    const captured = view("capturedOf(address owner)", uint256).using({
      other: { address: "0x01", abi: vaultAbi } as never,
    })`return 0;`;

    expect(build({ captured })).toThrow(
      "captured: .using({ other }) in capturedOf(address owner) is neither an ABI nor a source lens.",
    );
  });

  it("refuses substitutions and signatures without exactly one named input", () => {
    const tag = view("f(uint256 x)", uint256).using({});
    expect(() => (tag as (strings: readonly string[], ...values: unknown[]) => unknown)(["a", "b"], 1)).toThrow(
      /substitutions are refused/,
    );
    expect(() => view("f(uint256 x, uint256 y)" as string, uint256)).toThrow(/exactly one named input/);
    expect(() => view("f(uint256)", uint256)).toThrow(/exactly one named input/);
  });
});

describe("names", () => {
  const Position = struct("Position", { shares: uint256, assets: uint256 });
  /** An export, its contract and its entry point can share a name, and authors can name things like generated ones. */
  const named = {
    balanceOf: view("balanceOf(address owner)", uint256).using({ vault: vaultAbi })`
      return vault.balanceOf(owner);
    `,
    Position: view("positionOf(address slot0)", Position).using({ I0: vaultAbi, Lens: vaultAbi })`
      uint256 shares = I0.balanceOf(slot0);
      return Position(shares, Lens.convertToAssets(shares));
    `,
  };

  it("never collides with generated names", () => {
    const artifacts = buildLenses(named, `${OUT}-names`);

    expect(artifacts.balanceOf!.abi).toContainEqual(expect.objectContaining({ type: "function", name: "balanceOf" }));
    expect(artifacts.Position!.slots).toEqual(["I0", "Lens"]);
  });

  it("refuses author names with $, which generated names use", () => {
    expect(() => struct("$Lens", { x: uint256 })).toThrow(/not a Solidity identifier/);
    expect(() => view("f$(uint256 x)", uint256)).toThrow(/exactly one named input/);
    expect(() => view("f(uint256 $x)", uint256)).toThrow(/exactly one named input/);
    expect(() => view("f(uint256 x)", uint256).using({ $I0: answer })`return x;`).toThrow(
      /\.using\(\{ \$I0 \}\) is not a name without \$/,
    );
  });
});

describe("check", () => {
  const out = `${OUT}-check`;

  it("passes on an unchanged tree, and names what is stale or missing without writing", () => {
    fs.rmSync(out, { recursive: true, force: true });
    buildLenses({ sharesOf, answer }, out);
    expect(() => buildLenses({ sharesOf, answer }, out, { check: true })).not.toThrow();

    const edited = view("answerOf(uint256 x)", uint256).using({})`return x + 43;`;
    fs.rmSync(`${out}/sharesOf.json`);

    expect(() => buildLenses({ sharesOf, answer: edited }, out, { check: true })).toThrow(
      [
        `the lenses in ${out} are out of date; build them again:`,
        `  missing: ${out}/sharesOf.json`,
        `  stale: ${out}/answer.sol`,
        `  stale: ${out}/answer.json`,
        `  stale: ${out}/index.js`,
      ].join("\n"),
    );
    expect(fs.readFileSync(`${out}/answer.sol`, "utf8")).toContain("return x + 42;");
    expect(fs.existsSync(`${out}/sharesOf.json`)).toBe(false);
  });

  it("removes the files of a removed lens, and check mode names them", () => {
    fs.rmSync(out, { recursive: true, force: true });
    buildLenses({ sharesOf, answer }, out);
    fs.writeFileSync(`${out}/notes.json`, "{}");

    expect(() => buildLenses({ sharesOf }, out, { check: true })).toThrow(
      [
        `the lenses in ${out} are out of date; build them again:`,
        `  stale: ${out}/index.js`,
        `  stale: ${out}/index.d.ts`,
        `  extra: ${out}/answer.sol`,
        `  extra: ${out}/answer.json`,
      ].join("\n"),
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

  it("writes the same tree from any working directory", () => {
    buildLenses({ sharesOf, answer }, out);
    const cwd = process.cwd();
    try {
      process.chdir("test");
      expect(() => buildLenses({ sharesOf, answer }, `../${out}`, { check: true })).not.toThrow();
    } finally {
      process.chdir(cwd);
    }
  });
});

it("compiles for the EVM version asked, keyed in the cache", () => {
  const cancun = buildLenses({ sharesOf }, `${OUT}-cancun`).sharesOf!.bytecode;
  const paris = buildLenses({ sharesOf }, `${OUT}-paris`, { evmVersion: "paris" }).sharesOf!.bytecode;

  expect(paris).not.toBe(cancun);
  expect(buildLenses({ sharesOf }, `${OUT}-cancun`, { evmVersion: "cancun" }).sharesOf!.bytecode).toBe(cancun);
});
