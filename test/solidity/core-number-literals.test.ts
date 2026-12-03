/**
 * Integer literals that JavaScript and Solidity could read differently.
 *
 * A Number literal is a 64-bit float in JavaScript: above the safe integers it does not hold the value
 * it spells, and a compiler that lowers the module to older JavaScript prints the value it holds. So a
 * Number literal that is not a safe integer is refused in a body and in an assembly block, and asked
 * for as a bigint. A bigint written with 40 hexadecimal digits stays a number, where Solidity would
 * read the same digits as an address.
 */
import { beforeAll, describe, expect, it } from "vitest";

import { describePairs, type ExecutedPair, IMPORTS } from "./helpers/core.js";
import { emitJavaScript } from "./helpers/emit.js";
import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const UNSAFE = "is not a safe integer";
const OWNER = "0x52908400098527886E0F7030069857D2E4169EE7";

const SAFE = `${IMPORTS}
      import { add } from "@morpho-org/viem-dlc/solidity/yul";
      import { assembly } from "@morpho-org/viem-dlc/solidity";
      export const LargestSafeLens = lens({
        largestSafe(): [uint256, uint256] {
          return [9007199254740991, 0x1fffffffffffff];
        },
      });

      export const AboveLens = lens({
        above(): [uint256, uint256] {
          return [9_007_199_254_740_993n, 0x20000000000001n];
        },
      });

      export const WordLens = lens({
        word(x: uint256): uint256 {
          const sum = assembly("memory-safe", () => add(add(x, 9007199254740991), 9007199254740993n));
          return sum;
        },
      });
    `;

const WIDTHS = `${IMPORTS}
      export const OneLens = lens({
        one(): uint256 {
          return 0x0000000000000000000000000000000000000001n;
        },
      });

      export const SumLens = lens({
        sum(): uint256 {
          return 0x0000000000000000000000000000000000000001n + 1n;
        },
      });

      export const UnsuffixedLens = lens({
        unsuffixed(): uint256 {
          return 0x0000000000000000000000000000000000000002 + 1n;
        },
      });

      // As an address these digits would fail Solidity's checksum. As a number they need none.
      export const UncasedLens = lens({
        uncased(): uint256 {
          return 0x52908400098527886e0f7030069857d2e4169ee7n;
        },
      });

      export const ConvertedLens = lens({
        converted(): address {
          return address(uint160(0x52908400098527886e0f7030069857d2e4169ee7n));
        },
      });

      export const OwnerLens = lens({
        owner(): address {
          return "${OWNER}";
        },
      });

      // Solidity refuses 39 and 41 digits as a misspelled address, so they are padded too.
      export const NearLens = lens({
        near(): [uint256, uint256] {
          return [0x000000000000000000000000000000000000001n, 0x00000000000000000000000000000000000000001n];
        },
      });

      // 38 and 42 digits are numbers as they are written.
      export const ApartLens = lens({
        apart(): [uint256, uint256] {
          return [0x00000000000000000000000000000000000001n, 0x000000000000000000000000000000000000000001n];
        },
      });
    `;

const pairs: Record<string, ExecutedPair> = {
  "the largest safe integer as a Number, and bigints above it: largestSafe": {
    ts: SAFE,
    lens: "LargestSafeLens",
    solidity: `
      contract LargestSafeLens {
          function largestSafe() external view returns (uint256, uint256) {
              return (9007199254740991, 0x1fffffffffffff);
          }
      }
    `,
    calls: [{ functionName: "largestSafe" }],
  },
  "the largest safe integer as a Number, and bigints above it: above": {
    ts: SAFE,
    lens: "AboveLens",
    solidity: `
      contract AboveLens {
          function above() external view returns (uint256, uint256) {
              return (9007199254740993, 0x20000000000001);
          }
      }
    `,
    calls: [{ functionName: "above" }],
  },
  "the largest safe integer as a Number, and bigints above it: word": {
    ts: SAFE,
    lens: "WordLens",
    solidity: `
      contract WordLens {
          function word(uint256 x) external view returns (uint256) {
              uint256 sum;
              assembly ("memory-safe") {
                  sum := add(add(x, 9007199254740991), 9007199254740993)
              }
              return sum;
          }
      }
    `,
    calls: [{ functionName: "word", args: [1n] }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: one": {
    ts: WIDTHS,
    lens: "OneLens",
    solidity: `
      contract OneLens {
          function one() external view returns (uint256) {
              return 0x000000000000000000000000000000000000000001;
          }
      }
    `,
    calls: [{ functionName: "one" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: sum": {
    ts: WIDTHS,
    lens: "SumLens",
    solidity: `
      contract SumLens {
          function sum() external view returns (uint256) {
              return 0x000000000000000000000000000000000000000001 + 1;
          }
      }
    `,
    calls: [{ functionName: "sum" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: unsuffixed": {
    ts: WIDTHS,
    lens: "UnsuffixedLens",
    solidity: `
      contract UnsuffixedLens {
          function unsuffixed() external view returns (uint256) {
              return 0x000000000000000000000000000000000000000002 + 1;
          }
      }
    `,
    calls: [{ functionName: "unsuffixed" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: uncased": {
    ts: WIDTHS,
    lens: "UncasedLens",
    solidity: `
      contract UncasedLens {
          function uncased() external view returns (uint256) {
              return 0x0052908400098527886e0f7030069857d2e4169ee7;
          }
      }
    `,
    calls: [{ functionName: "uncased" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: converted": {
    ts: WIDTHS,
    lens: "ConvertedLens",
    solidity: `
      contract ConvertedLens {
          function converted() external view returns (address) {
              return address(uint160(0x0052908400098527886e0f7030069857d2e4169ee7));
          }
      }
    `,
    calls: [{ functionName: "converted" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: owner": {
    ts: WIDTHS,
    lens: "OwnerLens",
    solidity: `
      contract OwnerLens {
          function owner() external view returns (address) {
              return ${OWNER};
          }
      }
    `,
    calls: [{ functionName: "owner" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: near": {
    ts: WIDTHS,
    lens: "NearLens",
    solidity: `
      contract NearLens {
          function near() external view returns (uint256, uint256) {
              return (0x000000000000000000000000000000000000000001, 0x000000000000000000000000000000000000000001);
          }
      }
    `,
    calls: [{ functionName: "near" }],
  },
  "a bigint of 40 hexadecimal digits is a number, and a quoted one is an address: apart": {
    ts: WIDTHS,
    lens: "ApartLens",
    solidity: `
      contract ApartLens {
          function apart() external view returns (uint256, uint256) {
              return (0x00000000000000000000000000000000000001, 0x000000000000000000000000000000000000000001);
          }
      }
    `,
    calls: [{ functionName: "apart" }],
  },
};

describePairs("integer literals JavaScript and Solidity could read differently", pairs);

describe("a Number literal that is not a safe integer", () => {
  const lens = (literal: string) => `${IMPORTS}
export const Lens = lens({
  f(x: uint256): uint256 {
    return x + ${literal};
  },
});
`;

  for (const [name, literal] of [
    ["one above the largest safe integer", "9007199254740992"],
    ["an integer JavaScript rounds", "9007199254740993"],
    ["written with separators", "9_007_199_254_740_993"],
    ["written in hexadecimal", "0x20000000000001"],
    ["2 ** 256 - 1 written out", "115792089237316195423570985008687907853269984665640564039457584007913129639935"],
    ["a fraction", "1.5"],
    ["a fraction below one", ".5"],
    ["an exponent too large to be exact", "1e21"],
  ] as const)
    it(`is refused in a body: ${name}`, async () => {
      const code = lens(literal);
      const diagnostic = await expectRejection(code, { message: UNSAFE, ...positionIn(code, literal) });
      expect(diagnostic.message).toContain("n suffix");
    });

  it("is refused in an assembly block", async () => {
    const code = `${IMPORTS}
import { assembly } from "@morpho-org/viem-dlc/solidity";
import { add } from "@morpho-org/viem-dlc/solidity/yul";
export const Lens = lens({
  f(x: uint256): uint256 {
    const sum = assembly("memory-safe", () => add(x, 9007199254740993));
    return sum;
  },
});
`;
    const diagnostic = await expectRejection(code, { message: UNSAFE, ...positionIn(code, "9007199254740993") });
    expect(diagnostic.message).toContain("n suffix");
  });

  it("is refused in a helper another module declares, at the helper's literal", async () => {
    const helper = `import { internal, pure, uint256 } from "@morpho-org/viem-dlc/solidity";
export const read = internal(pure().returns(uint256), () => 9007199254740993);
`;
    await expectRejection(
      {
        "lens.ts": `import { lens, uint256 } from "@morpho-org/viem-dlc/solidity";
import { read } from "./helper.js";
export const Lens = lens({
  f(): uint256 {
    return read();
  },
});
`,
        "helper.ts": helper,
      },
      { message: UNSAFE, file: "helper.ts", ...positionIn(helper, "9007199254740993") },
    );
  });
});

describe("a helper as tsc emits it for ES2020", () => {
  const lens = `import { lens, uint256 } from "@morpho-org/viem-dlc/solidity";
import { read } from "./helper.js";
export const Lens = lens({
  f(): uint256 {
    return read();
  },
});
`;
  const helper = (literal: string) => `import { internal, pure, uint256 } from "@morpho-org/viem-dlc/solidity";
export const read = internal(pure().returns(uint256), () => ${literal});
`;
  const sources = { number: helper("9_007_199_254_740_993"), bigint: helper("9_007_199_254_740_993n") };
  let emitted: typeof sources;
  beforeAll(() => {
    emitted = emitJavaScript(sources, "es2020");
  });

  it("spells the value JavaScript holds for a Number, which is not the value the source spells", () => {
    expect(sources.number).toContain("9_007_199_254_740_993)");
    expect(emitted.number).toContain("9007199254740992)");
  });

  it("is refused for the Number, from the source and from the emitted JavaScript alike", async () => {
    await expectRejection(
      { "lens.ts": lens, "helper.ts": sources.number },
      { message: UNSAFE, file: "helper.ts", ...positionIn(sources.number, "9_007_199_254_740_993") },
    );
    await expectRejection(
      { "lens.ts": lens, "helper.js": emitted.number },
      { message: UNSAFE, file: "helper.js", ...positionIn(emitted.number, "9007199254740992") },
    );
  });

  it("is the same Solidity and the same bytecode for the bigint", async () => {
    expect(emitted.bigint).toContain("9007199254740993n)");
    const fromSource = await buildSnippet({ "lens.ts": lens, "helper.ts": sources.bigint });
    const fromEmitted = await buildSnippet({ "lens.ts": lens, "helper.js": emitted.bigint });
    expect(fromSource.lenses[0]?.printed.solidity).toContain("return 9007199254740993;");
    expect(fromEmitted.lenses[0]?.printed.solidity).toBe(fromSource.lenses[0]?.printed.solidity);
    expect(fromEmitted.lenses[0]?.artifact.bytecode).toBe(fromSource.lenses[0]?.artifact.bytecode);
  });
});
