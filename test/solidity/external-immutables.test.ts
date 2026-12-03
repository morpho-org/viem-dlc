/**
 * Immutables: a module-level `immutable(T)` is a Solidity immutable and a constructor argument, in the order the
 * lens captures them, and `Lens.with({ … })` supplies the values.
 *
 * The lenses below are written inline and go through the Vite plugin (see vitest.config.ts), so by the time
 * this module runs each is its compiled lens, and with() is the real one.
 */
import { address, iface, immutable, internal, lens, uint8, uint256, view } from "@morpho-org/viem-dlc/solidity";
import { encodeAbiParameters, getAddress, getContractAddress, parseAbi, parseAbiParameters } from "viem";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { type Evm, requireAnvil, startAnvil } from "./helpers/anvil.js";
import {
  buildSnippet,
  type CompiledPair,
  compilePair,
  expectSameAst,
  expectSameExecution,
  type FixtureCall,
} from "./helpers/harness.js";
import { deployMocks, type Mocks, withConstructorArgs } from "./helpers/mocks.js";

const TOKEN = "0x00000000000000000000000000000000000004d2";

const IFeed = iface({ price: view(address).returns(uint256) });
const FEED = immutable(IFeed);
const SCALE = immutable(uint256);
const SHIFT = immutable(uint8);

const scaled = internal(view(uint256).returns(uint256), (x) => x * SCALE);

// The key is the name with() takes; the order here is the constructor's.
const ScaledFeedLens = lens(
  { feed: FEED, scale: SCALE, shift: SHIFT },
  {
    quote(token: address): uint256 {
      return scaled(FEED.price(token)) << SHIFT;
    },
  },
);

const FeedLens = lens(
  { feed: FEED },
  {
    feed(): address {
      return address(FEED);
    },
  },
);

/** A snippet and each lens it holds, by contract name, with the Solidity a person wrote for it. */
interface ImmutablesFixture {
  ts: string;
  lenses: Record<string, string>;
}

const IFEED = `
  interface IFeed {
      function price(address) external view returns (uint256);
  }
`;

const fixtures = {
  "immutables, read by an entry point and a helper": {
    ts: `
      import { address, iface, immutable, internal, lens, uint8, uint256, view } from "@morpho-org/viem-dlc/solidity";

      const IFeed = iface({ price: view(address).returns(uint256) });
      const FEED = immutable(IFeed);
      const SCALE = immutable(uint256);
      const SHIFT = immutable(uint8);

      const scaled = internal(view(uint256).returns(uint256), (x) => x * SCALE);

      export const ScaledFeedLens = lens({ feed: FEED, scale: SCALE, shift: SHIFT }, {
        quote(token: address): uint256 {
          return scaled(FEED.price(token)) << SHIFT;
        },
      });

      export const FeedLens = lens({ feed: FEED }, {
        feed(): address {
          const feed = FEED;
          return address(feed);
        },
      });
    `,
    lenses: {
      ScaledFeedLens: `
        ${IFEED}
        contract ScaledFeedLens {
            IFeed immutable FEED;
            uint256 immutable SCALE;
            uint8 immutable SHIFT;

            constructor(IFeed FEED_, uint256 SCALE_, uint8 SHIFT_) {
                FEED = FEED_;
                SCALE = SCALE_;
                SHIFT = SHIFT_;
            }

            function quote(address token) external view returns (uint256) {
                return scaled(FEED.price(token)) << SHIFT;
            }

            function scaled(uint256 x) internal view returns (uint256) {
                return x * SCALE;
            }
        }
      `,
      FeedLens: `
        ${IFEED}
        contract FeedLens {
            IFeed immutable FEED;

            constructor(IFeed FEED_) {
                FEED = FEED_;
            }

            function feed() external view returns (address) {
                IFeed feed = FEED;
                return address(feed);
            }
        }
      `,
    },
  },
  "a constructor parameter never takes a name the lens declares": {
    ts: `
      import { immutable, lens, uint8, uint256 } from "@morpho-org/viem-dlc/solidity";

      const SCALE = immutable(uint256);
      const SCALE_ = immutable(uint8);

      export const ShiftLens = lens({ SCALE_, SCALE }, {
        shifted(x: uint256): uint256 {
          return (x * SCALE) << SCALE_;
        },
      });
    `,
    lenses: {
      ShiftLens: `
        contract ShiftLens {
            uint8 immutable SCALE_;
            uint256 immutable SCALE;

            constructor(uint8 SCALE__, uint256 SCALE___) {
                SCALE_ = SCALE__;
                SCALE = SCALE___;
            }

            function shifted(uint256 x) external view returns (uint256) {
                return (x * SCALE) << SCALE_;
            }
        }
      `,
    },
  },
} satisfies Record<string, ImmutablesFixture>;

/** The pair of one lens of a fixture. */
const pairOf = (name: keyof typeof fixtures, lens: string): Promise<CompiledPair> => {
  const fixture: ImmutablesFixture = fixtures[name];
  return compilePair({ ts: fixture.ts, lens, solidity: fixture.lenses[lens] as string });
};

describe("fixture pairs: immutables", () => {
  describe("the printed Solidity is the handwritten Solidity", () => {
    for (const [name, fixture] of Object.entries(fixtures))
      it(name, async () => {
        for (const [lens, solidity] of Object.entries(fixture.lenses))
          expectSameAst(await compilePair({ ts: fixture.ts, lens, solidity }));
      });
  });

  describe.skipIf(!requireAnvil())("both execute to the same bytes", () => {
    let evm: Evm;
    let mocks: Mocks;
    beforeAll(async () => {
      evm = await startAnvil();
      mocks = await deployMocks(evm);
    });
    afterAll(() => evm?.stop());

    it("immutables, read by an entry point and a helper", async () => {
      const quoted = await pairOf("immutables, read by an entry point and a helper", "ScaledFeedLens");
      const feeds = await pairOf("immutables, read by an entry point and a helper", "FeedLens");
      const quote: FixtureCall[] = [{ functionName: "quote", args: [TOKEN] }];
      const feed: FixtureCall[] = [{ functionName: "feed" }];
      const [price] = await expectSameExecution(evm, withConstructorArgs(quoted, [mocks.feed, 3n, 4]), quote);
      const [read] = await expectSameExecution(evm, withConstructorArgs(feeds, [mocks.feed]), feed);
      // The mock feed prices a token at its address modulo a million, plus one.
      expect(BigInt(price?.data ?? 0)).toBe(((BigInt(TOKEN) % 1_000_000n) + 1n) * 3n * 16n);
      expect(read?.data).toBe(encodeAbiParameters(parseAbiParameters("address"), [mocks.feed]));
      // Other constructor arguments are another lens: the feed that reverts, and a scale that overflows.
      const [broken] = await expectSameExecution(evm, withConstructorArgs(quoted, [mocks.broken, 3n, 4]), quote);
      expect(broken?.data.slice(0, 10)).toBe("0x08c379a0");
      await expectSameExecution(evm, withConstructorArgs(feeds, [mocks.broken]), feed);
      const [overflow] = await expectSameExecution(
        evm,
        withConstructorArgs(quoted, [mocks.feed, 2n ** 255n, 4]),
        quote,
      );
      expect(overflow?.data.slice(0, 10)).toBe("0x4e487b71");
    });

    it("a constructor parameter never takes a name the lens declares", async () => {
      const pair = await pairOf("a constructor parameter never takes a name the lens declares", "ShiftLens");
      const [shifted] = await expectSameExecution(evm, withConstructorArgs(pair, [4, 3n]), [
        { functionName: "shifted", args: [5n] },
      ]);
      expect(BigInt(shifted?.data ?? 0)).toBe(5n * 3n * 16n);
    });
  });
});

describe("an inline lens with immutables, through the Vite plugin", () => {
  it("is compiled with a constructor that takes them in the order the contract lists them", () => {
    expect(ScaledFeedLens.abi).toContainEqual({
      type: "constructor",
      stateMutability: "nonpayable",
      inputs: [
        { name: "FEED_", type: "address", internalType: "contract IFeed" },
        { name: "SCALE_", type: "uint256", internalType: "uint256" },
        { name: "SHIFT_", type: "uint8", internalType: "uint8" },
      ],
    });
  });

  // The ABI's type lists that constructor, so reading a name off every entry does not typecheck.
  it("has the constructor its ABI type lists: the one entry without a name", () => {
    const entries = ScaledFeedLens.abi.map((entry) =>
      entry.type === "function" ? entry.name : entry.inputs.map((input) => input.type),
    );
    expect(entries).toHaveLength(2);
    expect(entries).toEqual(expect.arrayContaining(["quote", ["address", "uint256", "uint8"]]));
    expect(ScaledFeedLens.abi.filter((entry) => !("name" in entry))).toHaveLength(1);
  });

  it("with() appends the values to the bytecode, by the names the contract lists them under", () => {
    const feed = "0x00000000000000000000000000000000000000aa";
    const call = ScaledFeedLens.with({ shift: 4, feed, scale: 3n });
    const initcode =
      `${ScaledFeedLens.bytecode}${encodeAbiParameters(parseAbiParameters("address, uint256, uint8"), [feed, 3n, 4]).slice(2)}` as const;
    expect(call.factoryData.endsWith(initcode.slice(2))).toBe(true);
    expect(call.address).toBe(
      getContractAddress({
        opcode: "CREATE2",
        from: call.factory,
        salt: `0x${call.factoryData.slice(2, 66)}`,
        bytecode: initcode,
      }),
    );
    expect(ScaledFeedLens.with({ shift: 5, feed, scale: 3n }).address).not.toBe(call.address);
  });

  describe.skipIf(!requireAnvil())("executed", () => {
    let evm: Evm;
    let mocks: Mocks;
    beforeAll(async () => {
      evm = await startAnvil();
      mocks = await deployMocks(evm);
    });
    afterAll(() => evm?.stop());

    it("through viem's deployless call, the immutables round-trip", async () => {
      const lens = ScaledFeedLens.with({ feed: mocks.feed, scale: 3n, shift: 4 });
      const feed = FeedLens.with({ feed: mocks.feed });
      expect(await evm.client.readContract({ ...feed, functionName: "feed" })).toBe(getAddress(mocks.feed));
      const price = await evm.client.readContract({
        abi: parseAbi(["function price(address) view returns (uint256)"]),
        address: mocks.feed,
        functionName: "price",
        args: [TOKEN],
      });
      expect(await evm.client.readContract({ ...lens, functionName: "quote", args: [TOKEN] })).toBe((price * 3n) << 4n);
    });

    it("other values are another lens at another address", async () => {
      const lens = ScaledFeedLens.with({ feed: mocks.broken, scale: 1n, shift: 0 });
      const feed = FeedLens.with({ feed: mocks.broken });
      expect(lens.address).not.toBe(ScaledFeedLens.with({ feed: mocks.feed, scale: 1n, shift: 0 }).address);
      expect(await evm.client.readContract({ ...feed, functionName: "feed" })).toBe(getAddress(mocks.broken));
      await expect(evm.client.readContract({ ...lens, functionName: "quote", args: [TOKEN] })).rejects.toThrow(
        /broken/,
      );
    });
  });
});

describe("what the transform prints for immutables", () => {
  it("is each immutable once, under its own name, however the contract's key spells it", async () => {
    const built = await buildSnippet(fixtures["immutables, read by an entry point and a helper"].ts);
    const solidity = built.lenses.find((found) => found.resolved.name === "ScaledFeedLens")?.printed.solidity ?? "";
    expect(solidity).toContain("    IFeed immutable FEED;\n    uint256 immutable SCALE;\n    uint8 immutable SHIFT;\n");
    expect(solidity).toContain("constructor(IFeed FEED_, uint256 SCALE_, uint8 SHIFT_) {");
    expect(solidity).not.toMatch(/immutable (feed|scale|shift)\b/);
  });
});
