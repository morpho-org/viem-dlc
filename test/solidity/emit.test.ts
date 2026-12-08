/** The Solidity the build emits, and how it refuses what it cannot build. */
import fs from "node:fs";

import { describe, expect, it } from "vitest";

import { buildLenses } from "../../src/solidity/build/index.js";
import { address, bool, struct, uint256, view, withContracts } from "../../src/solidity/index.js";

import { positionFor, sharesFor, splitFor } from "./fixtures/author/src/lenses.ts";
import { vaultAbi } from "./fixtures/author/src/vault.ts";

const OUT = "test/solidity/.generated/emit";
const solidity = (name: string) => fs.readFileSync(`${OUT}/${name}.sol`, "utf8");
const count = (text: string, part: string) => text.split(part).length - 1;

const withVault = withContracts(vaultAbi);

const sharedFor = withVault((vault) => {
  const sharesOf = sharesFor(vault);
  return view("sharedOf(address owner)", uint256).using({ first: sharesOf, second: sharesOf })`
    return first(owner) + second(owner);
  `;
});

const separateFor = withVault(
  (vault) =>
    view("separateOf(address owner)", uint256).using({ first: sharesFor(vault), second: sharesFor(vault) })`
    return first(owner) + second(owner);
  `,
);

const orderedFor = withVault(
  (vault) =>
    view("orderedOf(address owner)", struct("Ordered", { z: uint256, a: address, m: bool })).using({ vault })`
    return Ordered({ z: vault.balanceOf(owner), a: owner, m: true });
  `,
);

/** A lens with no contracts is a root of its own. */
const answer = view("answerOf(uint256 x)", uint256).using({})`
    return x + 42;
  `;

const brokenFor = withVault(
  (vault) =>
    view("brokenOf(address owner)", uint256).using({ vault })`
    uint256 shares = vault.balanceOf(owner);
    return vault.convertToAsset(shares);
  `,
);

describe("emitted source", () => {
  const artifacts = buildLenses(
    { positionFor, splitFor, sharedFor, separateFor, orderedFor, answer, notALens: uint256, alsoNot: 7 },
    OUT,
  );

  it("builds every factory and contract-free lens, and ignores other exports", () => {
    expect(Object.keys(artifacts)).toEqual([
      "positionFor",
      "splitFor",
      "sharedFor",
      "separateFor",
      "orderedFor",
      "answer",
    ]);
    expect(artifacts.answer!.slots).toEqual([]);
    expect(fs.readFileSync(`${OUT}/index.d.ts`, "utf8")).toContain(
      'export declare const answer: Lens<"answerOf(uint256 x)", Scalar<"uint256">>;',
    );
    expect(fs.readFileSync(`${OUT}/index.js`, "utf8")).toMatch(/^export const answer = compiled\(\{.*\}\)\(\);$/m);
  });

  it("emits one helper per descriptor object", () => {
    expect(count(solidity("sharedFor"), "function sharesOf$(")).toBe(1);
    expect(solidity("sharedFor")).toContain("first = sharesOf$;");
    expect(solidity("sharedFor")).toContain("second = sharesOf$;");
    expect(count(solidity("separateFor"), "function sharesOf$(")).toBe(1);
    expect(count(solidity("separateFor"), "function sharesOf$1(")).toBe(1);
  });

  it("declares each helper's own aliases, so one name can mean different contracts", () => {
    const text = solidity("splitFor");
    const [, child, parent] = text.split(/\n {2}\/\/ /);
    expect(child).toMatch(/^sharesOf\(address owner\)[\s\S]*\$I0 vault = \$slot1;/);
    expect(parent).toMatch(/^splitOf\(address owner\)[\s\S]*\$I0 vault = \$slot0;/);
    expect(text).toContain("constructor($I0 slot0, $I0 slot1) {");
    expect(artifacts.splitFor!.abi.find((item) => item.type === "constructor")).toMatchObject({
      inputs: [{ type: "address" }, { type: "address" }],
    });
  });

  it("copies each body verbatim, before one external function", () => {
    const text = solidity("positionFor");
    expect(text).toContain(
      "    $I0 vault = $slot0;\n    function (address) internal view returns (uint256) sharesOf = sharesOf$;\n    uint256 shares = sharesOf(owner);\n    return Position({ shares: shares, assets: vault.convertToAssets(shares) });\n  \n  }",
    );
    expect(count(text.slice(text.indexOf("contract $Lens")), " external ")).toBe(1);
    expect(artifacts.positionFor!.abi.filter((item) => item.type === "function")).toMatchObject([
      { name: "positionOf", stateMutability: "view", inputs: [{ name: "owner", type: "address" }] },
    ]);
  });

  it("returns a struct as one tuple with its fields in declaration order", () => {
    const [orderedOf] = artifacts.orderedFor!.abi.filter((item) => item.type === "function");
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
    expect(fs.readFileSync(`${OUT}/index.d.ts`, "utf8")).toContain(
      'type Abi0 = readonly [{ readonly "type": "constructor"; readonly "stateMutability": "nonpayable";',
    );
    expect(fs.readFileSync(`${OUT}/index.d.ts`, "utf8")).toContain(
      'export declare const splitFor: (contract0: Contract<Abi0>, contract1: Contract<Abi0>) => Lens<"splitOf(address owner)", Struct<"Position", { "shares": Scalar<"uint256">; "assets": Scalar<"uint256"> }>>;',
    );
    expect(fs.readFileSync(`${OUT}/index.js`, "utf8")).toMatch(/^export const splitFor = compiled\(\{"abi":/m);
    expect(JSON.parse(fs.readFileSync(`${OUT}/splitFor.json`, "utf8"))).toEqual(artifacts.splitFor);
  });
});

describe("refusals", () => {
  const build = (manifest: object) => () => buildLenses(manifest as never, `${OUT}-refused`);

  it("maps a solc error inside a body to the author file and line", () => {
    const source = fs.readFileSync("test/solidity/emit.test.ts", "utf8").split("\n");
    const line = source.findIndex((text) => text.includes("vault.convertToAsset(shares)")) + 1;
    const column = source[line - 1]!.indexOf("vault.convertToAsset") + 1;

    expect(build({ brokenFor })).toThrow(
      `brokenFor: solc rejected the lens\n  test/solidity/emit.test.ts:${line}:${column}: TypeError: Member "convertToAsset" not found`,
    );
    expect(fs.readFileSync(`${OUT}-refused/brokenFor.sol`, "utf8")).toContain("vault.convertToAsset(shares)");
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

    expect(build({ loopFor: loop })).toThrow("loopFor: the lenses form a cycle: loopFor → again");
  });

  it("rejects one struct name with two layouts", () => {
    const Position = struct("Position", { shares: uint256 });
    const conflictFor = withVault(
      (vault) => view("conflictOf(address owner)", Position).using({ vault, positionOf: positionFor(vault) })`
        return Position(positionOf(owner).shares);
      `,
    );

    expect(build({ conflictFor })).toThrow(
      "conflictFor: struct Position has two layouts: struct Position { uint256 shares; uint256 assets; } and struct Position { uint256 shares; }",
    );
  });

  it("throws when a factory reads a symbolic address", () => {
    const eagerFor = withVault((vault) => {
      if (vault.address === "0x") throw new Error("unreachable");
      return sharesFor(vault);
    });

    expect(build({ eagerFor })).toThrow("eagerFor: argument 0 is symbolic while lenses build, so it has no address.");
  });

  it("names what .using cannot capture", () => {
    const capturedFor = withVault(
      (vault) => view("capturedOf(address owner)", uint256).using({ vault, other: { address: "0x01", abi: vaultAbi } })`
        return 0;
      `,
    );

    expect(build({ capturedFor })).toThrow(
      "capturedFor: .using({ other }) in capturedOf(address owner) is neither a factory argument nor a source lens.",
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
    balanceOf: withVault(
      (vault) => view("balanceOf(address owner)", uint256).using({ vault })`
      return vault.balanceOf(owner);
    `,
    ),
    Position: withVault(
      (I0) => view("positionOf(address slot0)", Position).using({ I0, sharesOf: sharesFor(I0) })`
      uint256 shares = sharesOf(slot0);
      return Position(shares, I0.convertToAssets(shares));
    `,
    ),
  };

  it("never collides with generated names", () => {
    const artifacts = buildLenses(named, `${OUT}-names`);

    expect(artifacts.balanceOf!.abi).toContainEqual(expect.objectContaining({ type: "function", name: "balanceOf" }));
    expect(artifacts.Position!.abi).toContainEqual(expect.objectContaining({ type: "function", name: "positionOf" }));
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
    buildLenses({ sharesFor, answer }, out);
    expect(() => buildLenses({ sharesFor, answer }, out, { check: true })).not.toThrow();

    const edited = view("answerOf(uint256 x)", uint256).using({})`return x + 43;`;
    fs.rmSync(`${out}/sharesFor.json`);

    expect(() => buildLenses({ sharesFor, answer: edited }, out, { check: true })).toThrow(
      [
        `the lenses in ${out} are out of date; build them again:`,
        `  missing: ${out}/sharesFor.json`,
        `  stale: ${out}/answer.sol`,
        `  stale: ${out}/answer.json`,
        `  stale: ${out}/index.js`,
      ].join("\n"),
    );
    expect(fs.readFileSync(`${out}/answer.sol`, "utf8")).toContain("return x + 42;");
    expect(fs.existsSync(`${out}/sharesFor.json`)).toBe(false);
  });

  it("writes the same tree from any working directory", () => {
    buildLenses({ sharesFor, answer }, out);
    const cwd = process.cwd();
    try {
      process.chdir("test");
      expect(() => buildLenses({ sharesFor, answer }, `../${out}`, { check: true })).not.toThrow();
    } finally {
      process.chdir(cwd);
    }
  });
});

it("compiles for the EVM version asked, keyed in the cache", () => {
  const cancun = buildLenses({ sharesFor }, `${OUT}-cancun`)!.sharesFor!.bytecode;
  const paris = buildLenses({ sharesFor }, `${OUT}-paris`, { evmVersion: "paris" })!.sharesFor!.bytecode;

  expect(paris).not.toBe(cancun);
  expect(buildLenses({ sharesFor }, `${OUT}-cancun`, { evmVersion: "cancun" }).sharesFor!.bytecode).toBe(cancun);
});
