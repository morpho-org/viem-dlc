/**
 * The runtime entry as production sees it: stubs that do nothing, and the compiled-lens wrapper.
 *
 * This file names the package only through its source path, so the build integration leaves it alone:
 * the `contract(…)` below runs uncompiled, as it would in a tool with no integration.
 */
import { getContractAddress, parseAbi } from "viem";
import { describe, expect, it } from "vitest";

import * as solidity from "../../src/solidity/index.js";
import * as yul from "../../src/solidity/yul.js";

const { address, compiledLens, contract, iface, immutable, internal, lens, library, pure, Struct, uint256, view } =
  solidity;

describe("declarations", () => {
  it("are inert: declaring a lens module's parts runs nothing and throws nothing", () => {
    class Position extends Struct({ owner: address, shares: uint256 }) {}
    const IPriceFeed = iface({ latest: view().returns(uint256) });
    const FEED = immutable(IPriceFeed);
    const double = internal(pure(uint256).returns(uint256), (x) => x * 2n);
    const Lib = library("Lib", { f: pure(uint256).returns(uint256) }).implementation({ f: (x) => double(x) });
    expect([Position, IPriceFeed, FEED, double, Lib].every((value) => value !== undefined)).toBe(true);
    expect(view(uint256).returns(Position)).toMatchObject({
      mutability: "view",
      inputs: [uint256],
      outputs: [Position],
    });
  });

  it("throw when something that only means something in a body is run", () => {
    const double = internal(pure(uint256).returns(uint256), (x) => x * 2n);
    for (const run of [
      () => double(1n),
      () => uint256(1n),
      () => solidity.keccak256("0x"),
      () => solidity.abi.encode(1n),
      () => solidity.block.timestamp,
      () => solidity.gasleft(),
      () => solidity.require(true),
      () => solidity.revert(),
      () => new (Struct({ a: uint256 }))(),
      () => yul.mload(0),
    ])
      expect(run).toThrow(/only meaningful inside/);
  });
});

describe("a lens no build integration compiled", () => {
  const Lens = contract("Uncompiled", { f: pure(uint256).returns(uint256) }).implementation({ f: (x) => x });

  it("throws on first use and names the integrations", () => {
    expect(Lens.name).toBe("Uncompiled");
    for (const use of [() => Lens.abi, () => Lens.bytecode, () => Lens.with()]) {
      expect(use).toThrow(/the lens Uncompiled was not compiled/);
      expect(use).toThrow(/solidity\/vite.*solidity\/next.*solidity\/register/);
      // The two places a lens can be, and what repairs each.
      expect(use).toThrow(/in your own source, add the build integration of the tool that loads it/);
      expect(use).toThrow(/from an installed package, that package has to ship it compiled/);
    }
  });
});

describe("a lens({ … }) no build integration compiled", () => {
  const uncompiled = lens({
    double(x: solidity.uint256): solidity.uint256 {
      return x * 2n;
    },
  });

  it("throws on first use, names its method and names the integrations", () => {
    for (const use of [
      () => uncompiled.name,
      () => uncompiled.abi,
      () => uncompiled.bytecode,
      () => uncompiled.with(),
      () => uncompiled.each(undefined as never, [1n]),
      () => uncompiled(1n),
    ]) {
      expect(use).toThrow(/the lens written as lens\(\{ double\(…\) \{ … \} \}\) was not compiled/);
      expect(use).toThrow(/solidity\/vite.*solidity\/next.*solidity\/register/);
      expect(use).toThrow(/in your own source, add the build integration of the tool that loads it/);
    }
  });
});

describe("a lens({ … }) with captures that no build integration compiled", () => {
  const FEED = immutable(iface({ latest: view().returns(uint256) }));
  const uncompiled = lens(
    { FEED },
    {
      latest(x: solidity.uint256): solidity.uint256 {
        return x;
      },
    },
  );

  it("throws on first use, and names the method that follows its captures", () => {
    for (const use of [
      () => uncompiled.abi,
      () => uncompiled.with({ FEED: "0x00000000000000000000000000000000000000aa" }),
    ])
      expect(use).toThrow(/the lens written as lens\(\{ latest\(…\) \{ … \} \}\) was not compiled/);
  });
});

describe("compiledLens, for a lens written lens({ … })", () => {
  const abi = parseAbi(["constructor(address feed)", "function f(uint256) view returns (uint256)"]);
  const made = compiledLens({ name: "L", abi, bytecode: "0x600a600c", immutables: ["FEED"], method: "f" });
  const feed = "0x00000000000000000000000000000000000000aa";
  const bind = made.with as (immutables: object) => ReturnType<typeof made.with>;

  it("is a function that carries the name, the ABI and the bytecode, and cannot be changed", () => {
    expect(typeof made).toBe("function");
    expect({ ...made }).toMatchObject({ name: "L", abi, bytecode: "0x600a600c" });
    expect(Object.isFrozen(made)).toBe(true);
  });

  it("called as a function, it throws: the call means something only in the body of another lens", () => {
    expect(made as unknown as () => never).toThrow(
      /the lens L is called as a function only inside the body of another lens/,
    );
    expect(made as unknown as () => never).toThrow(/use L\.each\(client, args\), or pass L\.with\(…\) to viem/);
  });

  it("with() takes a contract as viem holds one for an address", () => {
    expect(bind({ FEED: { address: feed, abi: [] } })).toEqual(bind({ FEED: feed }));
    expect(bind({ FEED: feed }).factoryData.endsWith("aa")).toBe(true);
  });

  it("a lens written contract(…) is an object, with no each and nothing to call", () => {
    const declared = compiledLens({ name: "L", abi, bytecode: "0x600a600c", immutables: ["FEED"] });
    expect(typeof declared).toBe("object");
    expect(Object.keys(declared)).toEqual(["name", "abi", "bytecode", "with"]);
    expect(declared.with).toBeTypeOf("function");
  });
});

describe("compiledLens", () => {
  const abi = parseAbi(["constructor(address feed, uint256 scale)", "function f(uint256) view returns (uint256)"]);
  const lens = compiledLens({ name: "L", abi, bytecode: "0x600a600c", immutables: ["FEED", "SCALE"] });

  it("exposes the name, the ABI and the bytecode", () => {
    expect(lens).toMatchObject({ name: "L", abi, bytecode: "0x600a600c" });
  });

  it("with() gives viem's deployless descriptor, constructor arguments in declared order", () => {
    const feed = "0x00000000000000000000000000000000000000aa";
    const call = (lens.with as (immutables: object) => ReturnType<typeof lens.with>)({ SCALE: 7n, FEED: feed });
    const initcode = `0x600a600c${"aa".padStart(64, "0")}${"7".padStart(64, "0")}` as const;
    expect(call).toEqual({
      abi,
      factory: "0x4e59b44847b379578588920cA78FbF26c0B4956C",
      factoryData: `0x${"0".repeat(40)}51A1E51A1E51A1E51A1E51A1${initcode.slice(2)}`,
      address: getContractAddress({
        opcode: "CREATE2",
        from: "0x4e59b44847b379578588920cA78FbF26c0B4956C",
        salt: `0x${"0".repeat(40)}51A1E51A1E51A1E51A1E51A1`,
        bytecode: initcode,
      }),
    });
  });

  it("with() encodes a number given for a small integer, as viem reads one", () => {
    const small = compiledLens({
      name: "S",
      abi: parseAbi(["constructor(uint8 decimals, uint48 expiry)"]),
      bytecode: "0x600a",
      immutables: ["DECIMALS", "EXPIRY"],
    });
    const call = (small.with as (immutables: object) => ReturnType<typeof small.with>)({
      DECIMALS: 18,
      EXPIRY: 2 ** 40,
    });
    expect(call.factoryData.endsWith(`600a${"12".padStart(64, "0")}${"10000000000".padStart(64, "0")}`)).toBe(true);
  });

  it("with() refuses a missing immutable", () => {
    expect(() =>
      (lens.with as (immutables: object) => unknown)({ FEED: "0x00000000000000000000000000000000000000aa" }),
    ).toThrow(/missing "SCALE"/);
  });

  it("a lens without immutables is its bytecode", () => {
    const plain = compiledLens({ name: "P", abi: [], bytecode: "0x00", immutables: [] });
    expect(plain.with().factoryData.endsWith("51A1E51A1E51A1E51A1E51A100")).toBe(true);
  });
});

describe("the yul entry", () => {
  it("exports no opcode that writes state", () => {
    const writers = [
      "sstore",
      "tstore",
      "call",
      "callcode",
      "delegatecall",
      "create",
      "create2",
      "selfdestruct",
      "log0",
      "log1",
      "log2",
      "log3",
      "log4",
    ];
    expect(Object.keys(yul).filter((name) => writers.includes(name))).toEqual([]);
  });
});
