/**
 * Typed Yul as TypeScript writes it: what is only TypeScript is erased inside a block as it is outside
 * one, a block's value may be a comparison or have a named elementary type, and what solc refuses about
 * a name is reported at that name.
 */
import { beforeAll, describe, expect, it } from "vitest";

import { describePairs, type ExecutedPair } from "./helpers/core.js";
import { emitJavaScript } from "./helpers/emit.js";
import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const HEAD = `import { address, assembly, bool, internal, lens, pure, uint8, uint256 } from "@morpho-org/viem-dlc/solidity";
import { add, gt, lt, mload, mstore, mul } from "@morpho-org/viem-dlc/solidity/yul";
`;

// A this parameter and types declared in the block, in a function, in a branch and after the return.
const TRIPLED = `const value = assembly("memory-safe", function (this: void) {
      type Word = bigint;
      interface Unused {
        word: Word;
      }
      const n: Word = 3n;
      const triple = (y: Word): Word => {
        type Inner = Word;
        return mul(y, 3n);
        type AfterInner = Inner;
      };
      let sum: Word = add(triple(x), n);
      if (gt(x, 100n)) {
        type Branch = Word;
        sum = add(sum, 1n);
      }
      return sum;
      type After = Unused;
    });
    return value;`;

// A block that is a statement: the type declared last does not make it a value, or hide that it is not.
const STORED = `assembly("memory-safe", function (this: void) {
      mstore(0n, x);
      type Last = bigint;
    });
    const word = assembly("memory-safe", () => mload(0n));
    return word;`;

const erased = `${HEAD}
export const ErasedLens = lens({
  tripled(x: uint256): uint256 {
    ${TRIPLED}
  },
});

export const StoredLens = lens({
  stored(x: uint256): uint256 {
    ${STORED}
  },
});
`;

/**
 * The same blocks in internal helpers of a module of their own. A compiler erases the annotations a lens
 * method is read from, so the JavaScript it emits for a module holds no lens; it still holds helpers that
 * a lens of a TypeScript module calls.
 */
const erasedBlocks = `${HEAD}
export const tripledBlock = internal(pure(uint256).returns(uint256), (x) => {
    ${TRIPLED}
});

export const storedBlock = internal(pure(uint256).returns(uint256), (x) => {
    ${STORED}
});
`;
const erasedEntry = `import { lens, uint256 } from "@morpho-org/viem-dlc/solidity";
import { storedBlock, tripledBlock } from "./blocks.js";

export const BlocksLens = lens({
  both(x: uint256): uint256 {
    return tripledBlock(x) + storedBlock(x);
  },
});
`;

const values = `${HEAD}
// A comparison is a word: 1 or 0.
export const ComparedLens = lens({
  compared(x: uint256): [uint256, uint256] {
    const atLeast = assembly("memory-safe", () => x >= 3n);
    const below = assembly("memory-safe", () => {
      return x < 3n;
    });
    return [atLeast, below];
  },
});

// The type named first is the type of the local, whatever elementary type it is.
export const SmallLens = lens({
  small(x: uint256): uint8 {
    const value = assembly(uint8, "memory-safe", () => add(x, 1n));
    return value;
  },
});

export const FlagLens = lens({
  flag(x: uint256): bool {
    const value = assembly(bool, "memory-safe", () => lt(x, 3n));
    return value;
  },
});

export const AccountLens = lens({
  account(x: uint256): address {
    const value = assembly(address, "memory-safe", () => x);
    return value;
  },
});
`;

const pairs: Record<string, ExecutedPair> = {
  "a block that declares types and takes a this parameter": {
    ts: erased,
    lens: "ErasedLens",
    solidity: `
      contract ErasedLens {
          function tripled(uint256 x) external view returns (uint256) {
              uint256 value;
              assembly ("memory-safe") {
                  let n := 3
                  function triple(y) -> r {
                      r := mul(y, 3)
                  }
                  let sum := add(triple(x), n)
                  if gt(x, 100) {
                      sum := add(sum, 1)
                  }
                  value := sum
              }
              return value;
          }
      }
    `,
    calls: [
      { functionName: "tripled", args: [0n] },
      { functionName: "tripled", args: [3n] },
      { functionName: "tripled", args: [101n] },
    ],
  },
  "a block that is a statement and declares a type last": {
    ts: erased,
    lens: "StoredLens",
    solidity: `
      contract StoredLens {
          function stored(uint256 x) external view returns (uint256) {
              assembly ("memory-safe") {
                  mstore(0, x)
              }
              uint256 word;
              assembly ("memory-safe") {
                  word := mload(0)
              }
              return word;
          }
      }
    `,
    calls: [{ functionName: "stored", args: [7n] }],
  },
  "a block whose value is a comparison": {
    ts: values,
    lens: "ComparedLens",
    solidity: `
      contract ComparedLens {
          function compared(uint256 x) external view returns (uint256, uint256) {
              uint256 atLeast;
              assembly ("memory-safe") {
                  atLeast := iszero(lt(x, 3))
              }
              uint256 below;
              assembly ("memory-safe") {
                  below := lt(x, 3)
              }
              return (atLeast, below);
          }
      }
    `,
    calls: [
      { functionName: "compared", args: [0n] },
      { functionName: "compared", args: [3n] },
      { functionName: "compared", args: [6n] },
    ],
  },
  "a block whose value has a named elementary type: uint8": {
    ts: values,
    lens: "SmallLens",
    solidity: `
      contract SmallLens {
          function small(uint256 x) external view returns (uint8) {
              uint8 value;
              assembly ("memory-safe") {
                  value := add(x, 1)
              }
              return value;
          }
      }
    `,
    calls: [
      { functionName: "small", args: [0n] },
      { functionName: "small", args: [6n] },
    ],
  },
  "a block whose value has a named elementary type: bool": {
    ts: values,
    lens: "FlagLens",
    solidity: `
      contract FlagLens {
          function flag(uint256 x) external view returns (bool) {
              bool value;
              assembly ("memory-safe") {
                  value := lt(x, 3)
              }
              return value;
          }
      }
    `,
    calls: [
      { functionName: "flag", args: [0n] },
      { functionName: "flag", args: [3n] },
    ],
  },
  "a block whose value has a named elementary type: address": {
    ts: values,
    lens: "AccountLens",
    solidity: `
      contract AccountLens {
          function account(uint256 x) external view returns (address) {
              address value;
              assembly ("memory-safe") {
                  value := x
              }
              return value;
          }
      }
    `,
    calls: [{ functionName: "account", args: [0x1234n] }],
  },
};

describePairs("typed Yul as TypeScript writes it", pairs);

describe("typed Yul: what is only TypeScript", () => {
  let javascript: string;
  beforeAll(() => {
    javascript = emitJavaScript({ blocks: erasedBlocks }).blocks;
  });

  it("is gone from the JavaScript a compiler makes of the block", () => {
    expect(erasedBlocks).toMatch(/this: void|type Word|interface Unused|: Word/);
    expect(javascript).not.toMatch(/this: void|type \w+ =|interface Unused|: Word/);
    expect(javascript).toContain("function ()");
  });

  it("prints the same Solidity from the TypeScript and from that JavaScript", async () => {
    const fromTypescript = await buildSnippet({ "lens.ts": erasedEntry, "blocks.ts": erasedBlocks });
    const fromJavascript = await buildSnippet({ "lens.ts": erasedEntry, "blocks.js": javascript });
    expect(fromTypescript.lenses[0]?.printed.solidity).toBe(fromJavascript.lenses[0]?.printed.solidity);
    expect(fromTypescript.lenses[0]?.artifact.bytecode).toBe(fromJavascript.lenses[0]?.artifact.bytecode);
  });

  it("does not make a parameter of a block's callback acceptable", async () => {
    const code = `${HEAD}
export const Lens = lens({
  f(x: uint256): uint256 {
    const value = assembly("memory-safe", function (this: void, y: bigint) {
      return add(x, y);
    });
    return value;
  },
});
`;
    await expectRejection(code, {
      message: "the callback of an assembly block takes no parameters",
      ...positionIn(code, "y: bigint"),
    });
  });

  it("does not make a return that is not the last statement acceptable", async () => {
    const code = `${HEAD}
export const Lens = lens({
  f(x: uint256): uint256 {
    assembly("memory-safe", () => {
      return x;
      type After = bigint;
      mstore(0n, x);
    });
    return x;
  },
});
`;
    await expectRejection(code, {
      message: "return word is the last statement of an assembly block",
      ...positionIn(code, "return x;"),
    });
  });
});

describe("typed Yul: what solc refuses about a name, at that name", () => {
  const SHADOWS = "This declaration shadows a declaration outside the inline assembly block.";
  const lens = (block: string) => `${HEAD}
export const Lens = lens({
  f(x: uint256): uint256 {
    const value = assembly("memory-safe", () => {
${block}
    });
    return value;
  },
});
`;
  it("the second local of one declaration", async () => {
    const code = lens("      const first = 1n,\n        x = 2n;\n      return first;");
    await expectRejection(code, { message: SHADOWS, ...positionIn(code, "x = 2n"), source: "solc" });
  });

  it("the first local of one declaration", async () => {
    const code = lens("      const x = 1n,\n        second = 2n;\n      return second;");
    await expectRejection(code, { message: SHADOWS, ...positionIn(code, "x = 1n"), source: "solc" });
  });

  it("a parameter of a function", async () => {
    const code = lens("      const pick = (y, mod) => y;\n      return pick(1n, 2n);");
    await expectRejection(code, {
      message: 'Cannot use builtin function name "mod" as identifier name.',
      ...positionIn(code, "mod) =>"),
      source: "solc",
    });
  });

  it("the name of a function", async () => {
    const code = lens("      const one = 1n,\n        sub = () => 2n;\n      return one;");
    await expectRejection(code, {
      message: 'Cannot use builtin function name "sub" as identifier name.',
      ...positionIn(code, "sub = () =>"),
      source: "solc",
    });
  });
});

describe("typed Yul: a name only TypeScript declares", () => {
  // The block is in a helper, so that the module a compiler emits for it is one the build still reads.
  const block = (statements: string, after = "") => `${HEAD}
export const f = internal(pure(uint256).returns(uint256), (x) => {
  const value = assembly("memory-safe", () => {
    ${statements}
  });${after}
  return value;
});
`;
  const entry = `import { lens, uint256 } from "@morpho-org/viem-dlc/solidity";
import { f } from "./blocks.js";

export const Lens = lens({
  g(x: uint256): uint256 {
    return f(x);
  },
});
`;
  const sources = {
    // The type is named like a local declared after the block, which the block would read too early.
    later: block("type later = bigint;\n    const n: later = 3n;\n    return add(x, n);", "\n  const later = x;"),
    // The type's name has a letter no Solidity name has.
    letters: block("type Größe = bigint;\n    const n: Größe = 3n;\n    return add(x, n);"),
    // The type is named like the name the printer gives what a function of the block returns.
    generated: block("type r = bigint;\n    const same = (q: r): r => q;\n    return same(x);"),
  };
  let javascript: Record<keyof typeof sources, string>;
  beforeAll(() => {
    javascript = emitJavaScript(sources);
  });

  it.each(Object.keys(sources) as (keyof typeof sources)[])(
    "prints the same Solidity with and without the type (%s)",
    async (name) => {
      expect(javascript[name]).not.toMatch(/\btype \S+ =/);
      const fromTypescript = await buildSnippet({ "lens.ts": entry, "blocks.ts": sources[name] });
      const fromJavascript = await buildSnippet({ "lens.ts": entry, "blocks.js": javascript[name] });
      expect(fromTypescript.lenses[0]?.printed.solidity).toBe(fromJavascript.lenses[0]?.printed.solidity);
      expect(fromTypescript.lenses[0]?.artifact.bytecode).toBe(fromJavascript.lenses[0]?.artifact.bytecode);
    },
  );

  it("gives a function of a block the same return name with and without the type", async () => {
    const solidity = (await buildSnippet({ "lens.ts": entry, "blocks.ts": sources.generated })).lenses[0]?.printed
      .solidity;
    expect(solidity).toContain("function same(q) -> r {");
  });
});
