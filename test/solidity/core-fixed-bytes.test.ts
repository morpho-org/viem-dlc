/**
 * Conversions to the fixed-size bytes types, spelled as in Solidity: from another fixed-size bytes
 * type, from `bytes`, from an integer of the same size and from a literal. The literal is a quoted
 * hexadecimal string, or zero: solc reads the bytes of any other number off its spelling, which a
 * compiler is free to change.
 */
import { beforeAll, describe, expect, it } from "vitest";

import { describePairs, type ExecutedPair, IMPORTS } from "./helpers/core.js";
import { emitJavaScript } from "./helpers/emit.js";
import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const WORD = "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

const CONVERSIONS = `${IMPORTS}
      import { uint32 } from "@morpho-org/viem-dlc/solidity";

      // A wider type is cut to its first bytes, and a narrower one is padded on the right.
      export const PrefixLens = lens({
        prefix(word: bytes32): bytes4 {
          return bytes4(word);
        },
      });

      export const WidenLens = lens({
        widen(selector: bytes4): bytes32 {
          return bytes32(selector);
        },
      });

      export const SameLens = lens({
        same(selector: bytes4, word: bytes32): [bytes4, bytes32] {
          return [bytes4(selector), bytes32(word)];
        },
      });

      export const HeadLens = lens({
        head(data: bytes): [bytes4, bytes32] {
          return [bytes4(data), bytes32(data)];
        },
      });

      // Zero is every byte zero in any spelling, as a Number and as a bigint.
      export const LiteralLens = lens({
        literal(): [bytes4, bytes32, bytes4, bytes32] {
          return [bytes4("0x313ce567"), bytes32(0), bytes4(0x00_00n), bytes32(Number(0n))];
        },
      });

      export const IntegerLens = lens({
        integer(small: uint32, large: uint256): [bytes4, bytes32] {
          return [bytes4(small), bytes32(large)];
        },
      });
    `;

const pairs: Record<string, ExecutedPair> = {
  "conversions to bytes4 and to bytes32: prefix": {
    ts: CONVERSIONS,
    lens: "PrefixLens",
    solidity: `
      contract PrefixLens {
          function prefix(bytes32 word) external view returns (bytes4) {
              return bytes4(word);
          }
      }
    `,
    calls: [{ functionName: "prefix", args: [WORD] }],
  },
  "conversions to bytes4 and to bytes32: widen": {
    ts: CONVERSIONS,
    lens: "WidenLens",
    solidity: `
      contract WidenLens {
          function widen(bytes4 selector) external view returns (bytes32) {
              return bytes32(selector);
          }
      }
    `,
    calls: [{ functionName: "widen", args: ["0x313ce567"] }],
  },
  "conversions to bytes4 and to bytes32: same": {
    ts: CONVERSIONS,
    lens: "SameLens",
    solidity: `
      contract SameLens {
          function same(bytes4 selector, bytes32 word) external view returns (bytes4, bytes32) {
              return (bytes4(selector), bytes32(word));
          }
      }
    `,
    calls: [{ functionName: "same", args: ["0x313ce567", WORD] }],
  },
  "conversions to bytes4 and to bytes32: head": {
    ts: CONVERSIONS,
    lens: "HeadLens",
    solidity: `
      contract HeadLens {
          function head(bytes calldata data) external view returns (bytes4, bytes32) {
              return (bytes4(data), bytes32(data));
          }
      }
    `,
    calls: [
      { functionName: "head", args: [WORD] },
      { functionName: "head", args: ["0x0102"] },
    ],
  },
  "conversions to bytes4 and to bytes32: literal": {
    ts: CONVERSIONS,
    lens: "LiteralLens",
    solidity: `
      contract LiteralLens {
          function literal() external view returns (bytes4, bytes32, bytes4, bytes32) {
              return (bytes4(hex"313ce567"), bytes32(0), bytes4(0x0000), bytes32(0));
          }
      }
    `,
    calls: [{ functionName: "literal" }],
  },
  "conversions to bytes4 and to bytes32: integer": {
    ts: CONVERSIONS,
    lens: "IntegerLens",
    solidity: `
      contract IntegerLens {
          function integer(uint32 small, uint256 large) external view returns (bytes4, bytes32) {
              return (bytes4(small), bytes32(large));
          }
      }
    `,
    calls: [{ functionName: "integer", args: [0x313ce567, 2n ** 255n + 1n] }],
  },
};

describePairs("conversions to fixed-size bytes", pairs);

const NUMBER = (type: string) =>
  `a number converted to ${type} is read by its spelling, which a compiler may change. Write the bytes as a quoted hexadecimal string: ${type}("0x…")`;

describe("a number converted to fixed-size bytes", () => {
  it.each([
    { what: "a Number in hexadecimal", type: "bytes4", argument: "0x313ce567" },
    { what: "a Number with separators", type: "bytes4", argument: "0x00_00_00_01" },
    { what: "a bigint in hexadecimal", type: "bytes4", argument: "0x00000001n" },
    { what: "a bigint in decimal", type: "bytes32", argument: "1n" },
    { what: "a number in parentheses", type: "bytes4", argument: "(0x00000001n)" },
    { what: "a number inside Number(…), which prints as the number", type: "bytes4", argument: "Number(0x00000001n)" },
    { what: "a module constant that is a number", type: "bytes4", argument: "SELECTOR" },
    { what: "a module constant that is another one", type: "bytes4", argument: "SAME" },
  ])("is refused at the conversion's argument: $what", async ({ type, argument }) => {
    const code = `${IMPORTS}
const SELECTOR = 0x00000001n;
const SAME = SELECTOR;
export const Lens = lens({
  f(): ${type} {
    return ${type}(${argument});
  },
});
`;
    await expectRejection(code, { message: NUMBER(type), ...positionIn(code, `${argument});`) });
  });

  describe("in a helper as tsc emits it for ES2020", () => {
    const lens = `${IMPORTS}
import { pick } from "./helper.js";
export const Lens = lens({
  read(): bytes4 {
    return pick();
  },
});
`;
    const helper = (argument: string) => `import { bytes4, internal, pure } from "@morpho-org/viem-dlc/solidity";
export const pick = internal(pure().returns(bytes4), () => bytes4(${argument}));
`;
    const sources = { number: helper("0x00_00_00_01"), quoted: helper('"0x00000001"') };
    let emitted: typeof sources;
    beforeAll(() => {
      emitted = emitJavaScript(sources, "es2020");
    });

    it("is spelled another way, and is refused from the source and from the emitted JavaScript alike", async () => {
      expect(emitted.number).toContain("bytes4(1)");
      await expectRejection(
        { "lens.ts": lens, "helper.ts": sources.number },
        { message: NUMBER("bytes4"), file: "helper.ts", ...positionIn(sources.number, "0x00_00_00_01") },
      );
      await expectRejection(
        { "lens.ts": lens, "helper.js": emitted.number },
        { message: NUMBER("bytes4"), file: "helper.js", ...positionIn(emitted.number, "1)") },
      );
    });

    it("written as a quoted string, prints the same Solidity from both", async () => {
      const fromSource = await buildSnippet({ "lens.ts": lens, "helper.ts": sources.quoted });
      const fromEmitted = await buildSnippet({ "lens.ts": lens, "helper.js": emitted.quoted });
      expect(fromSource.lenses[0]?.printed.solidity).toContain('return bytes4(hex"00000001");');
      expect(fromEmitted.lenses[0]?.printed.solidity).toBe(fromSource.lenses[0]?.printed.solidity);
    });
  });
});

describe("conversions to fixed-size bytes: rejections", () => {
  it("solc refuses an address, at the TypeScript position", async () => {
    const code = `${IMPORTS}
export const Lens = lens({
  f(a: address): bytes4 {
    return bytes4(a);
  },
});
`;
    await expectRejection(code, {
      message: 'Explicit type conversion not allowed from "address" to "bytes4".',
      ...positionIn(code, "bytes4(a)"),
      source: "solc",
    });
  });
});
