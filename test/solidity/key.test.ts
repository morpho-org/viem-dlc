/** A lens's key, which a build writes its artifact under and a call looks it up by, and the registries holding them. */
import { type AbiFunction, createPublicClient, custom, type Hex, parseAbi } from "viem";
import { describe, expect, it } from "vitest";

import {
  type ComposableLens,
  contract,
  type LensRegistry,
  type LensRegistryClient,
  scoped,
  struct,
  view,
  withLenses,
} from "../../src/solidity/index.js";
import { lensKey, sourceOf } from "../../src/solidity/lens.js";
import type { LensArtifact } from "../../src/solidity/runtime.js";

const keyOf = (lens: ComposableLens) => lensKey(sourceOf(lens)!);

const vaultAbi = parseAbi(["function balanceOf(address) view returns (uint256)"]);
const IVault = () => contract("./contracts/IVault.sol");
const Position = () => struct("Position { uint256 shares; uint256 assets; }");
/** A template's strings, as a tagged template passes them. */
const template = (body: string) => Object.assign([body], { raw: [body] }) as unknown as TemplateStringsArray;
/** Defined afresh on each call: equal sources are different objects. */
const sharesOf = (body = "return vault.balanceOf(owner);") =>
  view("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })(template(body));
const positionOf = (child: ComposableLens<AbiFunction, string> = sharesOf()) =>
  view("positionOf(address owner) returns (Position)").using({
    Position: Position(),
    sharesOf: child,
  })`return Position(sharesOf(owner), 0);`;

describe("lensKey", () => {
  it("is the same for the same source, defined twice", () => {
    expect(keyOf(positionOf())).toBe(keyOf(positionOf()));
    expect(keyOf(sharesOf().rename({ vault: "source" }))).toBe(keyOf(sharesOf().rename({ vault: "source" })));
    expect(keyOf(positionOf())).toMatch(/^0x[0-9a-f]{32}$/);
  });

  it("is the same whatever the signature's whitespace, which view() collapses", () => {
    const spaced = view(`sharesOf(
      address owner
    ) returns (uint256)`).using({ vault: vaultAbi })`return vault.balanceOf(owner);`;
    const plain = view("sharesOf(address owner) returns (uint256)").using({
      vault: vaultAbi,
    })`return vault.balanceOf(owner);`;
    expect(keyOf(spaced)).toBe(keyOf(plain));
  });

  const base = view("f(uint256 x) returns (uint256)").using({ vault: vaultAbi })`return x;`;
  it.each([
    ["the signature", view("g(uint256 x) returns (uint256)").using({ vault: vaultAbi })`return x;`],
    ["the body", view("f(uint256 x) returns (uint256)").using({ vault: vaultAbi })`return x + 1;`],
    ["the body's whitespace", view("f(uint256 x) returns (uint256)").using({ vault: vaultAbi })` return x;`],
    ["a slot's name", view("f(uint256 x) returns (uint256)").using({ token: vaultAbi })`return x;`],
    [
      "a slot's ABI",
      view("f(uint256 x) returns (uint256)").using({
        vault: parseAbi(["function balanceOf(address) view returns (uint128)"]),
      })`return x;`,
    ],
    ["a slot that is a contract", view("f(uint256 x) returns (uint256)").using({ vault: IVault() })`return x;`],
    [
      "a substitution",
      view("f(uint256 x) returns (uint256)").using({ vault: vaultAbi })`return ${IVault()}(address(0)).f(x);`,
    ],
    ["a struct", view("f(uint256 x) returns (uint256)").using({ vault: vaultAbi, Position: Position() })`return x;`],
    ["a rename", base.rename({ vault: "source" })],
  ])("changes with %s", (_, changed) => {
    expect(keyOf(changed)).not.toBe(keyOf(base));
  });

  it.each([
    ["path", contract("./contracts/Other.sol")],
    ["name", contract("./contracts/IVault.sol", "IOther")],
  ])("changes with a contract()'s %s", (_, other) => {
    const using = (value: ReturnType<typeof contract>) =>
      view("f(uint256 x) returns (uint256)").using({ vault: value })`return x;`;
    expect(keyOf(using(other))).not.toBe(keyOf(using(IVault())));
  });

  it("changes with the contract a struct is .from()", () => {
    const of = (from: ReturnType<typeof contract>) =>
      view("f(uint256 x) returns (Position)").using({ Position: Position().from(from) })`return Position(x, x);`;
    expect(keyOf(of(contract("./A.sol")))).not.toBe(keyOf(of(contract("./B.sol"))));
    expect(keyOf(of(contract("./A.sol")))).toBe(keyOf(of(contract("./A.sol"))));
  });

  it("changes with a child's source and a child's renames", () => {
    const key = keyOf(positionOf());
    expect(keyOf(positionOf(sharesOf("return vault.balanceOf(owner) + 1;")))).not.toBe(key);
    expect(keyOf(positionOf(sharesOf().rename({ vault: "source" })))).not.toBe(key);
    expect(keyOf(positionOf(sharesOf().rename({ vault: "source" })))).toBe(
      keyOf(positionOf(sharesOf().rename({ vault: "source" }))),
    );
    // A grandchild's change reaches the root.
    const root = (body: string) =>
      view("rootOf(address owner) returns (Position)").using({
        Position: Position(),
        positionOf: positionOf(sharesOf(body)),
      })`return positionOf(owner);`;
    expect(keyOf(root("return 1;"))).not.toBe(keyOf(root("return 2;")));
  });

  it("changes with the namespace scoped() gives, and keeps a child's own", () => {
    const answer = (define: typeof view) => define("answerOf(uint256 x) returns (uint256)").using({})`return x;`;
    const unscoped = keyOf(answer(view));
    const acme = keyOf(answer(scoped("@acme/pkg")));

    expect(acme).not.toBe(unscoped);
    expect(keyOf(answer(scoped("@other/pkg")))).not.toBe(acme);
    expect(keyOf(answer(scoped("@acme/pkg")))).toBe(acme);
    const parent = (define: typeof view, child: ComposableLens<AbiFunction, string>) =>
      define("doubleOf(uint256 x) returns (uint256)").using({ answer: child })`return answer(x) * 2;`;
    expect(keyOf(parent(view, answer(scoped("@acme/pkg"))))).not.toBe(keyOf(parent(view, answer(view))));
    expect(() => scoped("")).toThrow("scoped(namespace): name the package, like scoped('@acme/pkg')");
  });

  it("is computed when first asked for, and not for a lens nobody calls", () => {
    const cyclic: Record<string, ComposableLens> = {};
    // Defining a lens doesn't hash it: this cycle would throw if it did.
    const loop = view("loopOf(uint256 x) returns (uint256)").using(cyclic)`return again(x);`;
    cyclic.again = loop;
    expect(() => keyOf(loop)).toThrow("loopOf(uint256 x) returns (uint256): the lenses form a cycle");
  });
});

describe("contract", () => {
  it("records what it's given without resolving or reading it", () => {
    const missing = contract("./nowhere/Missing.sol", "Missing");
    expect([missing.kind, missing.path, missing.name]).toEqual(["contract", "./nowhere/Missing.sol", "Missing"]);
    // The stack names this file: the build resolves the path against it.
    expect(missing.stack).toContain("key.test.ts");
  });

  it("refuses a URL, whose value differs in a bundle", () => {
    expect(() => contract(new URL("file:///IVault.sol") as unknown as string)).toThrow(
      "contract(path): pass the path as a string, relative to this module, not a URL",
    );
  });
});

const artifact = (bytecode: Hex): LensArtifact => ({
  abi: parseAbi(["function f(uint256 x) view returns (uint256)"]),
  bytecode,
  slots: [],
});

describe("withLenses", () => {
  const base = () => createPublicClient({ transport: custom({ request: async () => null }) });
  const a: LensRegistry = { "0x01": artifact("0x60"), "0x02": artifact("0x61") };
  const b: LensRegistry = { "0x02": artifact("0x61"), "0x03": artifact("0x62") };

  it("merges the registries it's given", () => {
    expect(base().extend(withLenses(a, b)).lenses).toEqual({ ...a, ...b });
  });

  it("merges with the lenses a client already carries", () => {
    expect(base().extend(withLenses(a)).extend(withLenses(b)).lenses).toEqual({ ...a, ...b });
    expect(base().extend(withLenses()).lenses).toEqual({});
  });

  it("names the namespace a missing scoped lens needs, and the export a renamed lens needs", async () => {
    const answerOf = scoped("@acme/pkg")("answerOf(uint256 x) returns (uint256)").using({})`return x;`;
    const sharesOf = view("sharesOf(uint256 x) returns (uint256)").using({ vault: vaultAbi })`return x;`;
    const client = base().extend(withLenses(a)) as unknown as LensRegistryClient;

    await expect(answerOf(client, { args: [] })).rejects.toThrow(
      `@acme/pkg lens answerOf(…)@${keyOf(answerOf)} isn't in this client's lenses: add @acme/pkg's lens registry with withLenses(...)`,
    );
    const renamed = sharesOf.rename({ vault: "source" });
    const source = "0x0000000000000000000000000000000000000001";
    await expect(renamed(client, { args: [], contracts: { source } })).rejects.toThrow(
      `sharesOf(…)@${keyOf(renamed)} isn't in this client's lenses: renamed lenses are built only when exported: \`export const x = lens.rename(...)\``,
    );
  });

  it("refuses two registries holding different lenses under one key", () => {
    const clash: LensRegistry = { "0x01": artifact("0x63") };
    const scopedClash: LensRegistry = { "0x01": { ...artifact("0x63"), namespace: "@acme/pkg" } };
    expect(() => base().extend(withLenses(a, scopedClash))).toThrow(
      "withLenses: two registries, from an unscoped build and @acme/pkg, hold different artifacts under 0x01",
    );
    const message =
      "withLenses: two registries, from an unscoped build and an unscoped build, hold different artifacts under 0x01: one lens source, built from different .sol files or with different solc settings. Build them alike, or scope one package's lenses with scoped()";
    expect(() => base().extend(withLenses(a, clash))).toThrow(message);
    expect(() => base().extend(withLenses(a)).extend(withLenses(clash))).toThrow(message);
  });
});
