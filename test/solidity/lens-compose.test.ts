/**
 * Captures, composition and each(): a lens that lists its immutables, calls another lens, and reads
 * itself for many elements in one call.
 *
 * - lens({ vault }, { … }) lists the immutables the method uses. They are the constructor arguments of
 *   the contract, in the order written.
 * - A lens called in the body of another is an internal function of the caller: no second contract, no
 *   second call, and the caller's ABI is its own method alone.
 * - A lens called inside a try is an external call of the caller to itself, `try this.f(…)`: the called
 *   method is a public function of the caller, and is in its ABI.
 * - each(client, args, options) reads the method once for each element, through the lens reader.
 */
import path from "node:path";

import { address, iface, immutable, lens, Struct, uint256, view } from "@morpho-org/viem-dlc/solidity";
import {
  type Abi,
  type AbiFunction,
  type Address,
  createPublicClient,
  custom,
  defineChain,
  encodeAbiParameters,
  getContract,
  type Hex,
  http,
  pad,
  toFunctionSelector,
  toHex,
  zeroAddress,
} from "viem";
import { foundry } from "viem/chains";
import { describe, expect, it } from "vitest";

import { chainConfig, ethereumFacts } from "../../src/chains/index.js";
import { compile } from "../../src/solidity/build/compile.js";
import { findConfigFile, readConfig } from "../../src/solidity/build/config.js";
import { transformSync } from "../../src/solidity/build/index.js";
import { CREATE2_SALT } from "../../src/solidity/index.js";
import { type DeploylessConfig, deployless } from "../../src/transports/deployless/index.js";

import { requireAnvil } from "./helpers/anvil.js";
import { useEvm } from "./helpers/core.js";
import {
  buildSnippet,
  compilePair,
  compileSolidity,
  expectRejection,
  expectSameAst,
  positionIn,
  type Snippet,
} from "./helpers/harness.js";

const PACKAGE = "@morpho-org/viem-dlc/solidity";
const FILE = path.join(import.meta.dirname, "__fixtures__", "lens.ts");

// ---- the lenses of this file, compiled where it is loaded by the plugin of vitest.config.ts -----------------
const IERC4626 = iface({
  balanceOf: view(address).returns(uint256),
  convertToAssets: view(uint256).returns(uint256),
});
const vault = immutable(IERC4626);
class Position extends Struct({ shares: uint256, assets: uint256 }) {}

const sharesOf = lens(
  { vault },
  {
    sharesOf(owner: address): uint256 {
      return vault.balanceOf(owner);
    },
  },
);

const positionOf = lens(
  { vault },
  {
    positionOf(owner: address): Position {
      const shares = sharesOf(owner);
      return new Position({ shares, assets: vault.convertToAssets(shares) });
    },
  },
);

/** The same reads as positionOf, written in one method. */
const positionInline = lens(
  { vault },
  {
    positionOf(owner: address): Position {
      const shares = vault.balanceOf(owner);
      return new Position({ shares, assets: vault.convertToAssets(shares) });
    },
  },
);

// ---- the same module as text, for what the build prints -------------------------------------------------------
const HEAD = `import { address, iface, immutable, internal, lens, pure, Struct, uint256, view } from "${PACKAGE}";

export const IERC4626 = iface({ balanceOf: view(address).returns(uint256), convertToAssets: view(uint256).returns(uint256) });
const vault = immutable(IERC4626);
class Position extends Struct({ shares: uint256, assets: uint256 }) {}
`;
const SHARES = `export const sharesOf = lens({ vault }, {
  sharesOf(owner: address): uint256 { return vault.balanceOf(owner); },
});
`;
const POSITION = `export const positionOf = lens({ vault }, {
  positionOf(owner: address): Position {
    const shares = sharesOf(owner);
    return new Position({ shares, assets: vault.convertToAssets(shares) });
  },
});
`;
const PORTFOLIO = `${HEAD}${SHARES}${POSITION}`;
/** A lens that reads sharesOf inside a try, and reads zero where it reverts. */
const SHARES_OR_ZERO = `${HEAD}${SHARES}export const sharesOrZero = lens({ vault }, {
  sharesOrZeroOf(owner: address): uint256 {
    let shares = 0n;
    try {
      shares = sharesOf(owner);
    } catch {
      shares = 0n;
    }
    return shares;
  },
});
`;
const IERC4626_SOLIDITY = `
interface IERC4626 {
    function balanceOf(address) external view returns (uint256);
    function convertToAssets(uint256) external view returns (uint256);
}
`;
/** The Solidity a person writes for sharesOrZero. */
const SHARES_OR_ZERO_SOLIDITY = `${IERC4626_SOLIDITY}
contract sharesOrZero {
    IERC4626 immutable vault;

    constructor(IERC4626 vault_) {
        vault = vault_;
    }

    function sharesOrZeroOf(address owner) external view returns (uint256) {
        uint256 shares = 0;
        try this.sharesOf(owner) returns (uint256 r) {
            shares = r;
        } catch {
            shares = 0;
        }
        return shares;
    }

    function sharesOf(address owner) public view returns (uint256) {
        return vault.balanceOf(owner);
    }
}
`;

const functionsOf = (abi: readonly unknown[]) =>
  (abi as readonly AbiFunction[]).filter((entry) => entry.type === "function");

const lensNamed = async (snippet: Snippet, name: string) => {
  const built = await buildSnippet(snippet);
  const found = built.lenses.find((candidate) => candidate.resolved.name === name);
  if (!found) throw new Error(`the snippet has no lens ${name}`);
  return found;
};

// ---- a vault to read ------------------------------------------------------------------------------------------
/** A vault whose shares are ten times the owner's address, and whose assets are the shares times its rate. */
const MOCK_VAULT = `// SPDX-License-Identifier: MIT
pragma solidity ^0.8.0;

contract MockVault {
    uint256 public immutable rate;

    constructor(uint256 rate_) {
        rate = rate_;
    }

    function balanceOf(address owner) external pure returns (uint256) {
        require(owner != address(0), "zero owner");
        return uint256(uint160(owner)) * 10;
    }

    function convertToAssets(uint256 shares) external view returns (uint256) {
        return shares * rate;
    }
}
`;
const owner = (index: number): Address => pad(toHex(index), { size: 20 });
const positionAt = (index: number, rate: bigint) => ({
  shares: BigInt(index) * 10n,
  assets: BigInt(index) * 10n * rate,
});

/** Anvil runs geth's rules, which the lens reader is told through the chain. */
const anvilChain = defineChain({ ...foundry, ...chainConfig }).extend({ viemDlc: ethereumFacts });

describe("a lens with captures", () => {
  it("prints the Solidity written by hand with the same immutables", async () => {
    const ts = `${HEAD}export const shares = lens({ vault }, {
  sharesOf(owner: address): uint256 { return vault.balanceOf(owner); },
});`;
    const written = await lensNamed(ts, "shares");
    const pair = await compilePair({
      ts,
      solidity: `${IERC4626_SOLIDITY}
contract shares {
    IERC4626 immutable vault;

    constructor(IERC4626 vault_) {
        vault = vault_;
    }

    function sharesOf(address owner) external view returns (uint256) {
        return vault.balanceOf(owner);
    }
}
`,
    });
    expectSameAst(pair);
    expect(written.printed.solidity).toContain("IERC4626 immutable vault;");
    expect(written.printed.solidity).toContain("constructor(IERC4626 vault_)");
    expect(written.artifact.abi).toEqual(pair.handwritten.abi);
    expect(written.resolved.immutables.map((captured) => captured.key)).toEqual(["vault"]);
  });

  it("names each capture by its key, in the order written, and the constructor takes them in that order", async () => {
    const built = await lensNamed(
      `${HEAD}const scale = immutable(uint256);
export const scaled = lens({ factor: scale, source: vault }, {
  scaledOf(owner: address): uint256 { return vault.balanceOf(owner) * scale; },
});`,
      "scaled",
    );
    expect(built.resolved.immutables.map((captured) => captured.key)).toEqual(["factor", "source"]);
    const made = (built.artifact.abi as Abi).find((entry) => entry.type === "constructor");
    expect(made?.inputs.map((input) => input.type)).toEqual(["uint256", "address"]);
  });

  it("is rewritten to a compiled lens that knows its captures and its method", () => {
    const result = transformSync(`${HEAD}${SHARES}`, FILE, { resolve: () => undefined, addDependency: () => {} });
    const call = /__viemDlcCompiledLens\((\{.*\})\)/.exec(result?.code ?? "");
    const value = JSON.parse(call?.[1] ?? "null") as Record<string, unknown>;
    expect(Object.keys(value)).toEqual(["name", "abi", "bytecode", "immutables", "method"]);
    expect(value).toMatchObject({ name: "sharesOfLens", immutables: ["vault"], method: "sharesOf" });
    // The immutable was only the lens's, and goes with it.
    expect(result?.code).not.toMatch(/immutable\(|const vault/);
  });

  it("a method named like its const is in a contract named after the const, with Lens after it", async () => {
    const built = await lensNamed(PORTFOLIO, "sharesOfLens");
    expect(built.printed.solidity).toContain("contract sharesOfLens {");
    expect(functionsOf(built.artifact.abi).map((fn) => fn.name)).toEqual(["sharesOf"]);
    expect(sharesOf.name).toBe("sharesOfLens");
  });
});

describe("a lens that calls another lens", () => {
  it("has one function in its ABI, its own method, under its own selector", async () => {
    const functions = functionsOf(positionOf.abi);
    expect(functions.map((fn) => fn.name)).toEqual(["positionOf"]);
    expect(toFunctionSelector(functions[0] as AbiFunction)).toBe(toFunctionSelector("positionOf(address)"));
    expect(positionOf.abi.filter((entry) => entry.type === "constructor")).toHaveLength(1);
    expect(positionOf.abi).toHaveLength(2);
    // The build of the same module as text gives the same ABI.
    const built = await lensNamed(PORTFOLIO, "positionOfLens");
    expect(built.artifact.abi).toEqual(positionOf.abi);
  });

  it("holds the called lens's method as an internal function, under the method's own name", async () => {
    const { printed, resolved } = await lensNamed(PORTFOLIO, "positionOfLens");
    expect(printed.solidity).toContain("function positionOf(address owner) external view returns (Position memory)");
    expect(printed.solidity).toContain("function sharesOf(address owner) internal view returns (uint256)");
    expect(printed.solidity).toContain("uint256 shares = sharesOf(owner);");
    expect(printed.solidity.match(/\bcontract \w+/g)).toEqual(["contract positionOfLens"]);
    expect(resolved.entry.name).toBe("positionOf");
    // One immutable and one constructor argument, for the vault both methods read.
    expect(resolved.immutables.map((captured) => captured.key)).toEqual(["vault"]);
    expect(printed.solidity.match(/immutable vault;/g)).toHaveLength(1);
  });

  it("calls a lens of another module, under another name, with the helper and the struct it uses", async () => {
    const built = await lensNamed(
      {
        "lens.ts": `import { address, immutable, lens, uint256 } from "${PACKAGE}";
import { vault as source, quoteOf as quoted } from "./quote.js";

export const total = lens({ source }, {
  totalOf(owner: address): uint256 {
    const held = quoted(owner);
    return held.shares + held.assets;
  },
});
`,
        "quote.ts": `import { address, iface, immutable, internal, lens, pure, Struct, uint256, view } from "${PACKAGE}";

export const IERC4626 = iface({ balanceOf: view(address).returns(uint256), convertToAssets: view(uint256).returns(uint256) });
export const vault = immutable(IERC4626);
class Quote extends Struct({ shares: uint256, assets: uint256 }) {}
const twice = internal(pure(uint256).returns(uint256), (x) => x * 2n);

export const quoteOf = lens({ vault }, {
  quote(owner: address): Quote {
    const shares = twice(vault.balanceOf(owner));
    return new Quote({ shares, assets: vault.convertToAssets(shares) });
  },
});
`,
      },
      "total",
    );
    const { solidity } = built.printed;
    expect(solidity).toContain("struct Quote {");
    expect(solidity).toContain("function twice(uint256 x) internal pure returns (uint256)");
    expect(solidity).toContain("function quote(address owner) internal view returns (Quote memory)");
    expect(solidity).toContain("Quote memory held = quote(owner);");
    expect(functionsOf(built.artifact.abi).map((fn) => fn.name)).toEqual(["totalOf"]);
    expect(built.resolved.immutables.map((captured) => captured.key)).toEqual(["source"]);
    expect(built.resolved.files.some((file) => file.endsWith("quote.ts"))).toBe(true);
  });

  it("calls a lens inside a try as an external call of itself, so the called method is public", async () => {
    const pair = await compilePair({ ts: SHARES_OR_ZERO, lens: "sharesOrZero", solidity: SHARES_OR_ZERO_SOLIDITY });
    expectSameAst(pair);
    expect(pair.printed).toContain("try this.sharesOf(owner) returns (uint256 r) {");
    expect(pair.printed).toContain("function sharesOf(address owner) public view returns (uint256)");
    const { artifact } = await lensNamed(SHARES_OR_ZERO, "sharesOrZero");
    expect(artifact.abi).toEqual(pair.handwritten.abi);
    expect(functionsOf(artifact.abi).map((fn) => fn.name)).toEqual(["sharesOf", "sharesOrZeroOf"]);
  });

  it("holds a lens two of its lenses call once", async () => {
    const built = await lensNamed(
      `${HEAD}${SHARES}const doubled = lens({ vault }, { doubledOf(owner: address): uint256 { return sharesOf(owner) * 2n; } });
const tripled = lens({ vault }, { tripledOf(owner: address): uint256 { return sharesOf(owner) * 3n; } });
export const both = lens({ vault }, { bothOf(owner: address): uint256 { return doubled(owner) + tripled(owner); } });
`,
      "both",
    );
    expect(built.printed.solidity.match(/function sharesOf\(/g)).toHaveLength(1);
    expect(built.printed.solidity.match(/function \w+/g)).toEqual([
      "function balanceOf",
      "function convertToAssets",
      "function bothOf",
      "function sharesOf",
      "function doubledOf",
      "function tripledOf",
    ]);
  });
});

describe.skipIf(!requireAnvil())("read on a node", () => {
  const evm = useEvm();
  const vaults = new Map<bigint, Promise<Address>>();
  /** A vault of the given rate, deployed once. */
  const vaultOf = (rate: bigint): Promise<Address> => {
    const { bytecode } = compileSolidity(MOCK_VAULT, "MockVault");
    const deployed =
      vaults.get(rate) ?? evm().deploy(`${bytecode}${encodeAbiParameters([{ type: "uint256" }], [rate]).slice(2)}`);
    vaults.set(rate, deployed);
    return deployed;
  };
  /** A client that reads lenses through the deployless transport, and what it asked the node. */
  const reader = (config?: DeploylessConfig) => {
    const methods: string[] = [];
    const inner = http((evm().client.transport as unknown as { url: string }).url, { retryCount: 0 })({});
    const transport = custom(
      {
        request: (async (args: { method: string }) => {
          methods.push(args.method);
          return inner.request(args as never);
        }) as never,
      },
      { retryCount: 0 },
    );
    return {
      client: createPublicClient({ chain: anvilChain, transport: deployless(transport, config) }),
      ethCalls: () => methods.filter((method) => method === "eth_call").length,
    };
  };
  const initcodeOf = (factoryData: Hex): Hex => `0x${factoryData.slice(CREATE2_SALT.length)}`;

  it("the called lens's selector is not the contract's: only positionOf(address) answers", async () => {
    const lensAddress = await evm().deploy(initcodeOf(positionOf.with({ vault: await vaultOf(3n) }).factoryData));
    const argument = encodeAbiParameters([{ type: "address" }], [owner(7)]).slice(2);
    const own = await evm().call(lensAddress, `${toFunctionSelector("positionOf(address)")}${argument}`);
    expect(own.status).toBe("success");
    expect(own.data).toBe(encodeAbiParameters([{ type: "uint256" }, { type: "uint256" }], [70n, 210n]));
    const called = await evm().call(lensAddress, `${toFunctionSelector("sharesOf(address)")}${argument}`);
    expect(called).toEqual({ status: "revert", data: "0x" });
  });

  it("a try around a call of another lens catches its revert, as the Solidity written by hand does", async () => {
    const pair = await compilePair({ ts: SHARES_OR_ZERO, lens: "sharesOrZero", solidity: SHARES_OR_ZERO_SOLIDITY });
    const argument = encodeAbiParameters([{ type: "address" }], [await vaultOf(3n)]).slice(2);
    const [ported, handwritten] = [
      await evm().deploy(`${pair.ported.bytecode}${argument}`),
      await evm().deploy(`${pair.handwritten.bytecode}${argument}`),
    ];
    const call = (target: Address, selector: string, held: Address) =>
      evm().call(
        target,
        `${toFunctionSelector(selector)}${encodeAbiParameters([{ type: "address" }], [held]).slice(2)}`,
      );
    for (const [selector, held, expected] of [
      [
        "sharesOrZeroOf(address)",
        owner(7),
        { status: "success", data: encodeAbiParameters([{ type: "uint256" }], [70n]) },
      ],
      // The vault reverts for the zero address, and the try reads zero instead.
      [
        "sharesOrZeroOf(address)",
        zeroAddress,
        { status: "success", data: encodeAbiParameters([{ type: "uint256" }], [0n]) },
      ],
      // The called method answers on its own selector, and reverts as the vault does.
      ["sharesOf(address)", owner(7), { status: "success", data: encodeAbiParameters([{ type: "uint256" }], [70n]) }],
    ] as const) {
      const outcome = await call(ported, selector, held);
      expect(outcome, `${selector} ${held}`).toEqual(await call(handwritten, selector, held));
      expect(outcome, `${selector} ${held}`).toEqual(expected);
    }
    const reverted = await call(ported, "sharesOf(address)", zeroAddress);
    expect(reverted.status).toBe("revert");
    expect(reverted).toEqual(await call(handwritten, "sharesOf(address)", zeroAddress));
  });

  it("two bindings of one lens share its bytecode, differ in constructor arguments, and each reads its vault", async () => {
    const [a, b] = [await vaultOf(3n), await vaultOf(5n)];
    const [boundA, boundB] = [positionOf.with({ vault: a }), positionOf.with({ vault: b })];
    const argumentOf = (target: Address) => encodeAbiParameters([{ type: "address" }], [target]).slice(2);
    expect(boundA.factoryData).toBe(`${CREATE2_SALT}${positionOf.bytecode.slice(2)}${argumentOf(a)}`);
    expect(boundB.factoryData).toBe(`${CREATE2_SALT}${positionOf.bytecode.slice(2)}${argumentOf(b)}`);
    expect(boundA.address).not.toBe(boundB.address);
    expect(boundA.abi).toBe(boundB.abi);

    const { client } = reader();
    expect(await client.readContract({ ...boundA, functionName: "positionOf", args: [owner(4)] })).toEqual(
      positionAt(4, 3n),
    );
    expect(await client.readContract({ ...boundB, functionName: "positionOf", args: [owner(4)] })).toEqual(
      positionAt(4, 5n),
    );
    // A contract as viem holds one stands for its address.
    const contract = getContract({ address: a, abi: compileSolidity(MOCK_VAULT, "MockVault").abi, client });
    expect(positionOf.with({ vault: contract })).toEqual(boundA);
  });

  it("the build compiles the lens once: the second compile of what it printed is read from the cache", async () => {
    const { printed, resolved, artifact } = await lensNamed(PORTFOLIO, "positionOfLens");
    const config = readConfig(findConfigFile(FILE));
    const input = { contractName: resolved.name, solidity: printed.solidity };
    compile(input, config);
    const again = compile(input, config);
    expect(again).toMatchObject({ ok: true, cached: true, artifact });
    // What this file's positionOf was compiled from is the same Solidity, so it is the same bytecode.
    expect(artifact.bytecode).toBe(positionOf.bytecode);
  });

  it("each() reads every owner in one eth_call, as the lens that makes the same reads inline does", async () => {
    const owners = [1, 2, 3, 4, 5, 6, 7, 8].map(owner);
    const expected = [1, 2, 3, 4, 5, 6, 7, 8].map((index) => positionAt(index, 3n));
    const composed = reader();
    expect(await positionOf.each(composed.client, owners, { with: { vault: await vaultOf(3n) } })).toEqual({
      results: expected,
      skipped: [],
    });
    expect(composed.ethCalls()).toBe(1);

    const inline = reader();
    expect(await positionInline.each(inline.client, owners, { with: { vault: await vaultOf(3n) } })).toEqual({
      results: expected,
      skipped: [],
    });
    expect(inline.ethCalls()).toBe(1);
  });

  it("each() over several pages keeps the input order, and lists the owners the lens reverted for", async () => {
    // The vault reverts for the zero address, which is how a lens declines one element.
    const indices = Array.from({ length: 23 }, (_, at) => (at === 4 || at === 11 || at === 22 ? 0 : at + 1));
    const owners = indices.map((index) => (index ? owner(index) : zeroAddress));
    // A stated cost of five million gas an element puts a few elements in each call of thirty million.
    const { client, ethCalls } = reader({ gasLimit: 30_000_000 });
    const page = await positionOf.each(client, owners, {
      with: { vault: await vaultOf(5n) },
      batch: { gas: { fixed: 100_000, item: { avg: 5_000_000 } } },
      blockTag: "latest",
    });
    expect(ethCalls()).toBeGreaterThan(1);
    expect(page.skipped).toEqual([4, 11, 22]);
    expect(page.results).toEqual(indices.filter(Boolean).map((index) => positionAt(index, 5n)));
  });

  it("each() at a block before the vault exists skips every owner, and reads them at the block after", async () => {
    const { client } = reader();
    const deployedAt = await client.getBlockNumber();
    const fresh = await vaultOf(11n);
    const owners = [owner(1), owner(2)];
    expect(await sharesOf.each(client, owners, { with: { vault: fresh }, blockNumber: deployedAt })).toEqual({
      results: [],
      skipped: [0, 1],
    });
    expect(await sharesOf.each(client, owners, { with: { vault: fresh } })).toEqual({
      results: [10n, 20n],
      skipped: [],
    });
  });

  it("each() without its captures names the one that is missing", () => {
    const { client } = reader();
    const loose = sharesOf.each as unknown as (client: unknown, args: unknown[]) => Promise<unknown>;
    expect(() => loose(client, [owner(1)])).toThrow('sharesOfLens.with(…) is missing "vault"');
  });
});

describe("outside a lens body", () => {
  it("a compiled lens called as a function throws, and says how it is read", () => {
    expect(() => sharesOf(owner(1) as never)).toThrow(
      "the lens sharesOfLens is called as a function only inside the body of another lens, where the call is compiled. To read it, use sharesOfLens.each(client, args), or pass sharesOfLens.with(…) to viem.",
    );
    expect(typeof sharesOf).toBe("function");
    expect(Object.keys(sharesOf)).toEqual(["name", "abi", "bytecode", "with", "each"]);
    expect(Object.isFrozen(sharesOf)).toBe(true);
  });
});

// ---- what is refused ----------------------------------------------------------------------------------------------
/** [what is refused, the modules, the text the error points at, the message] */
type Rejection = readonly [name: string, code: Snippet, at: string, message: string];

const reject = (rejections: readonly Rejection[]) => {
  for (const [name, code, at, message] of rejections)
    it(name, async () => {
      const files = Object.entries(typeof code === "string" ? { "lens.ts": code } : code);
      const [file, text] = files.find(([, held]) => held.includes(at)) ?? ["", ""];
      const diagnostic = await expectRejection(code, { message, file, ...positionIn(text, at), source: "transform" });
      expect(diagnostic.message).toBe(message);
    });
};

const CAPTURE = "A lens lists the immutables it uses before its method, as lens({ vault }, { … })";
const READS = "{ f(owner: address): uint256 { return vault.balanceOf(owner); } }";

describe("captures that are not a list of the immutables the lens uses are refused where they are written", () => {
  reject([
    [
      "captures that are not an object literal",
      `${HEAD}const captures = { vault };\nexport const made = lens(captures, ${READS});\n`,
      "captures, {",
      "the captures of a lens are an object literal written in place, which lists its immutables: lens({ vault }, { … })",
    ],
    [
      "a third argument",
      `${HEAD}export const made = lens({ vault }, ${READS}, { extra: true });\n`,
      "{ extra",
      "lens(…) takes 2 arguments, and this is one more",
    ],
    [
      "a capture that is not an immutable",
      `${HEAD}export const made = lens({ vault: IERC4626 }, ${READS});\n`,
      "IERC4626 }, {",
      '"vault" must name a module-level immutable(…)',
    ],
    [
      "an immutable captured twice",
      `${HEAD}export const made = lens({ vault, again: vault }, ${READS});\n`,
      "vault }, {",
      '"again" lists an immutable the lens already captures',
    ],
    [
      "a name captured twice",
      `${HEAD}const other = immutable(IERC4626);\nexport const made = lens({ vault, vault: other }, ${READS});\n`,
      "vault: other",
      '"vault" is written twice in the captures of a lens',
    ],
    [
      "a spread in the captures",
      `${HEAD}const all = { vault };\nexport const made = lens({ ...all }, ${READS});\n`,
      "...all",
      "the captures of a lens can only have plain keys",
    ],
    [
      "an immutable the method uses and the lens does not capture",
      `${HEAD}export const made = lens(${READS});\n`,
      "vault.balanceOf(owner); } });",
      `"vault" is an immutable this lens does not capture. ${CAPTURE}`,
    ],
    [
      "an immutable a helper of the lens uses",
      `${HEAD}const held = internal(view(address).returns(uint256), (owner) => vault.balanceOf(owner));\nexport const made = lens({ f(owner: address): uint256 { return held(owner); } });\n`,
      "held(owner); }",
      `"held" uses the immutable "vault", which this lens does not capture. ${CAPTURE}`,
    ],
    [
      "an immutable a lens it calls captures",
      `${HEAD}${SHARES}export const made = lens({ f(owner: address): uint256 { return sharesOf(owner); } });\n`,
      "sharesOf(owner); } });",
      `the lens "sharesOf" captures the immutable "vault", which this lens does not capture. A lens that is called runs inside its caller, and reads the caller's immutables. ${CAPTURE}`,
    ],
    [
      "an immutable a lens of another module captures",
      {
        "lens.ts": `import { address, lens, uint256 } from "${PACKAGE}";\nimport { sharesOf as held } from "./shares.js";\nexport const made = lens({ f(owner: address): uint256 { return held(owner); } });\n`,
        "shares.ts": `${HEAD}${SHARES}`,
      },
      "held(owner); }",
      `the lens "held" captures the immutable "vault", which this lens does not capture. A lens that is called runs inside its caller, and reads the caller's immutables. ${CAPTURE}`,
    ],
    [
      "a capture nothing uses",
      `${HEAD}export const made = lens({ vault }, { f(x: uint256): uint256 { return x; } });\n`,
      "vault }, { f",
      '"vault" is captured, and nothing the lens runs uses it. A capture is a constructor argument: remove it',
    ],
    [
      "a second capture nothing uses",
      `${HEAD}const other = immutable(uint256);\nexport const made = lens({ vault, other }, ${READS});\n`,
      "other }, {",
      '"other" is captured, and nothing the lens runs uses it. A capture is a constructor argument: remove it',
    ],
  ]);
});

describe("a call of another lens that cannot be one function of the caller is refused where it is written", () => {
  const SHARED = (other: string) =>
    `"sharesOf" is also the name of ${other}. A name is printed in Solidity as it is written and is never changed, so two declarations of a lens cannot share one: rename one of them`;
  const ITSELF = (name: string) =>
    `the lens "${name}" is called from its own method, directly or through another lens. A lens does not call itself`;
  reject([
    [
      "a called lens whose method is named like the caller's",
      `${HEAD}${SHARES}export const more = lens({ vault }, { sharesOf(owner: address): uint256 { return sharesOf(owner) + 1n; } });\n`,
      "(owner: address): uint256 { return vault",
      SHARED("the entry point"),
    ],
    [
      "a called lens whose method is named like a helper of the caller",
      `${HEAD}const sharesOf = internal(pure(uint256).returns(uint256), (x) => x);
const held = lens({ vault }, { sharesOf(owner: address): uint256 { return vault.balanceOf(owner); } });
export const more = lens({ vault }, { f(owner: address): uint256 { return sharesOf(held(owner)); } });\n`,
      "(owner: address): uint256 { return vault",
      SHARED("a helper"),
    ],
    [
      "a called lens whose method is named like the caller's contract",
      `${HEAD}const held = lens({ vault }, { more(owner: address): uint256 { return vault.balanceOf(owner); } });
export const more = lens({ vault }, { f(owner: address): uint256 { return held(owner); } });\n`,
      "(owner: address): uint256 { return vault",
      '"more" is also the name of contract more. A name is printed in Solidity as it is written and is never changed, so two declarations of a lens cannot share one: rename one of them',
    ],
    [
      "a lens that calls itself",
      `${HEAD}export const loop = lens({ f(x: uint256): uint256 { return loop(x); } });\n`,
      "loop = lens",
      ITSELF("loop"),
    ],
    [
      "two lenses that call each other",
      `${HEAD}const first = lens({ f(x: uint256): uint256 { return second(x); } });
export const second = lens({ g(x: uint256): uint256 { return first(x); } });\n`,
      "first = lens",
      ITSELF("first"),
    ],
    [
      "a called lens that is not one method",
      {
        "lens.ts": `import { lens, uint256 } from "${PACKAGE}";\nimport { broken } from "./broken.js";\nexport const made = lens({ f(x: uint256): uint256 { return broken(x); } });\n`,
        "broken.ts": `import { lens, uint256 } from "${PACKAGE}";\nexport const broken = lens({});\n`,
      },
      "{});",
      "a lens has exactly one method, written as a method: const name = lens({ method(x: uint256): uint256 { … } })",
    ],
    [
      "a lens used as a value in another",
      `${HEAD}${SHARES}export const made = lens({ vault }, { f(owner: address): uint256 { return sharesOf.abi ? 1n : sharesOf(owner); } });\n`,
      "sharesOf.abi",
      '"sharesOf" is a helper and cannot be used as a value here',
    ],
  ]);
});
