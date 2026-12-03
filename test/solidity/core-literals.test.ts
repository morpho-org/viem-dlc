/**
 * The spelling of a literal: integers, strings, hex literals and address literals. Respelling a literal
 * is not arithmetic, so no value is computed.
 */
import { describe, expect, it } from "vitest";

import { describePairs, type ExecutedPair, IMPORTS } from "./helpers/core.js";
import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const OWNER = "0x52908400098527886E0F7030069857D2E4169EE7";
const WORD = "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

const INTEGERS = `${IMPORTS}
      // With the n suffix and without it.
      export const DecimalLens = lens({
        decimal(x: uint256): uint256 {
          return x + 0n + 7 + 1000000n;
        },
      });

      // A numeric separator is dropped.
      export const SeparatedLens = lens({
        separated(): [uint256, uint256, uint256] {
          return [60_000, 1_000_000n, 0xff_ffn];
        },
      });

      // The digits of a hexadecimal literal are kept as written.
      export const HexadecimalLens = lens({
        hexadecimal(): [uint256, uint256, uint256, uint8] {
          return [0x1fn, 0xDEADbeefn, 0X0an, 0x00ff];
        },
      });

      export const LargestLens = lens({
        largest(): uint256 {
          return 115792089237316195423570985008687907853269984665640564039457584007913129639935n;
        },
      });

      // An expression made only of literals is exact in Solidity, and it is printed, never computed.
      export const ExactLens = lens({
        exact(): uint256 {
          return (7n / 2n) * 2n;
        },
      });
    `;

// The snippet is raw, so a backslash below is a backslash of the TypeScript and of the Solidity.
const STRINGS = String.raw`${IMPORTS}
      export const PlainLens = lens({
        plain(): [string, string, string] {
          return ["", "text", 'single quoted, with a " in it'];
        },
      });

      export const EscapedLens = lens({
        escaped(): [string, string] {
          return ["a \"quoted\" word and a back\\slash", "it's"];
        },
      });

      // Control characters are written as escapes: Solidity takes none of them raw.
      export const ControlLens = lens({
        control(): string {
          return "tab\there\nnew line\r\0\x01\x1f\x7f end";
        },
      });

      // Anything outside ASCII makes the literal a unicode literal.
      export const AccentedLens = lens({
        accented(): [string, string] {
          return ["héllo wörld", "\u00e9 written as an escape"];
        },
      });

      export const AstralLens = lens({
        astral(): string {
          return "日本語 and 😀 and \u{1F600}";
        },
      });

      // Solidity's scanner ends a line on these three, so they are escaped inside a unicode literal.
      export const LineBreaksLens = lens({
        lineBreaks(): string {
          return "next\u0085line\u2028separator\u2029paragraph ✓";
        },
      });

      export const CheckedLens = lens({
        checked(x: uint256): uint256 {
          require(x > 0n, "x is zéro");
          if (x > 10n) revert("x > 10 ⚠");
          return x;
        },
      });
    `;

const HEX = `${IMPORTS}
      // A string of 0x and an even number of hexadecimal digits is a hex literal.
      export const SelectorLens = lens({
        selector(): [bytes4, bytes4] {
          const named = bytes4("0x313ce567");
          return ["0x313ce567", named];
        },
      });

      export const WordLens = lens({
        word(): bytes32 {
          return "${WORD}";
        },
      });

      export const RawLens = lens({
        raw(): [bytes, bytes, bytes] {
          return ["0x", "0xDEADbeef00", "0x00"];
        },
      });

      // With 40 digits it is an address literal, and a local declared from one is an address.
      export const OwnerLens = lens({
        owner(): [address, address] {
          const holder = "${OWNER}";
          return [holder, "${OWNER}"];
        },
      });

      export const IsOwnerLens = lens({
        isOwner(who: address): bool {
          return who == "${OWNER}";
        },
      });

      // Anything else is a string: an odd number of digits, a digit that is not hexadecimal, a capital X.
      export const NotHexLens = lens({
        notHex(): [string, string, string] {
          return ["0x123", "0xzz", "0X12"];
        },
      });
    `;

const pairs: Record<string, ExecutedPair> = {
  "integer literals: decimal": {
    ts: INTEGERS,
    lens: "DecimalLens",
    solidity: `
      contract DecimalLens {
          function decimal(uint256 x) external view returns (uint256) {
              return x + 0 + 7 + 1000000;
          }
      }
    `,
    calls: [{ functionName: "decimal", args: [1n] }],
  },
  "integer literals: separated": {
    ts: INTEGERS,
    lens: "SeparatedLens",
    solidity: `
      contract SeparatedLens {
          function separated() external view returns (uint256, uint256, uint256) {
              return (60000, 1000000, 0xffff);
          }
      }
    `,
    calls: [{ functionName: "separated" }],
  },
  "integer literals: hexadecimal": {
    ts: INTEGERS,
    lens: "HexadecimalLens",
    solidity: `
      contract HexadecimalLens {
          function hexadecimal() external view returns (uint256, uint256, uint256, uint8) {
              return (0x1f, 0xDEADbeef, 0x0a, 0x00ff);
          }
      }
    `,
    calls: [{ functionName: "hexadecimal" }],
  },
  "integer literals: largest": {
    ts: INTEGERS,
    lens: "LargestLens",
    solidity: `
      contract LargestLens {
          function largest() external view returns (uint256) {
              return 115792089237316195423570985008687907853269984665640564039457584007913129639935;
          }
      }
    `,
    calls: [{ functionName: "largest" }],
  },
  "integer literals: exact": {
    ts: INTEGERS,
    lens: "ExactLens",
    solidity: `
      contract ExactLens {
          function exact() external view returns (uint256) {
              return 7 / 2 * 2;
          }
      }
    `,
    calls: [{ functionName: "exact" }],
  },
  "string literals, inside printable ASCII and outside it: plain": {
    ts: STRINGS,
    lens: "PlainLens",
    solidity: `
      contract PlainLens {
          function plain() external view returns (string memory, string memory, string memory) {
              return ("", "text", 'single quoted, with a " in it');
          }
      }
    `,
    calls: [{ functionName: "plain" }],
  },
  "string literals, inside printable ASCII and outside it: escaped": {
    ts: STRINGS,
    lens: "EscapedLens",
    solidity: String.raw`
      contract EscapedLens {
          function escaped() external view returns (string memory, string memory) {
              return ("a \"quoted\" word and a back\\slash", "it's");
          }
      }
    `,
    calls: [{ functionName: "escaped" }],
  },
  "string literals, inside printable ASCII and outside it: control": {
    ts: STRINGS,
    lens: "ControlLens",
    solidity: String.raw`
      contract ControlLens {
          function control() external view returns (string memory) {
              return "tab\there\nnew line\r\x00\x01\x1f\x7f end";
          }
      }
    `,
    calls: [{ functionName: "control" }],
  },
  "string literals, inside printable ASCII and outside it: accented": {
    ts: STRINGS,
    lens: "AccentedLens",
    solidity: `
      contract AccentedLens {
          function accented() external view returns (string memory, string memory) {
              return (unicode"héllo wörld", unicode"é written as an escape");
          }
      }
    `,
    calls: [{ functionName: "accented" }],
  },
  "string literals, inside printable ASCII and outside it: astral": {
    ts: STRINGS,
    lens: "AstralLens",
    solidity: `
      contract AstralLens {
          function astral() external view returns (string memory) {
              return unicode"日本語 and 😀 and 😀";
          }
      }
    `,
    calls: [{ functionName: "astral" }],
  },
  "string literals, inside printable ASCII and outside it: lineBreaks": {
    ts: STRINGS,
    lens: "LineBreaksLens",
    solidity: String.raw`
      contract LineBreaksLens {
          function lineBreaks() external view returns (string memory) {
              return unicode"next\u0085line\u2028separator\u2029paragraph ✓";
          }
      }
    `,
    calls: [{ functionName: "lineBreaks" }],
  },
  "string literals, inside printable ASCII and outside it: checked": {
    ts: STRINGS,
    lens: "CheckedLens",
    solidity: `
      contract CheckedLens {
          function checked(uint256 x) external view returns (uint256) {
              require(x > 0, unicode"x is zéro");
              if (x > 10) revert(unicode"x > 10 ⚠");
              return x;
          }
      }
    `,
    calls: [
      { functionName: "checked", args: [5n] },
      { functionName: "checked", args: [0n], reverts: true },
      { functionName: "checked", args: [11n], reverts: true },
    ],
  },
  "hex literals and address literals: selector": {
    ts: HEX,
    lens: "SelectorLens",
    solidity: `
      contract SelectorLens {
          function selector() external view returns (bytes4, bytes4) {
              bytes4 named = bytes4(hex"313ce567");
              return (hex"313ce567", named);
          }
      }
    `,
    calls: [{ functionName: "selector" }],
  },
  "hex literals and address literals: word": {
    ts: HEX,
    lens: "WordLens",
    solidity: `
      contract WordLens {
          function word() external view returns (bytes32) {
              return hex"${WORD.slice(2)}";
          }
      }
    `,
    calls: [{ functionName: "word" }],
  },
  "hex literals and address literals: raw": {
    ts: HEX,
    lens: "RawLens",
    solidity: `
      contract RawLens {
          function raw() external view returns (bytes memory, bytes memory, bytes memory) {
              return (hex"", hex"DEADbeef00", hex"00");
          }
      }
    `,
    calls: [{ functionName: "raw" }],
  },
  "hex literals and address literals: owner": {
    ts: HEX,
    lens: "OwnerLens",
    solidity: `
      contract OwnerLens {
          function owner() external view returns (address, address) {
              address holder = ${OWNER};
              return (holder, ${OWNER});
          }
      }
    `,
    calls: [{ functionName: "owner" }],
  },
  "hex literals and address literals: isOwner": {
    ts: HEX,
    lens: "IsOwnerLens",
    solidity: `
      contract IsOwnerLens {
          function isOwner(address who) external view returns (bool) {
              return who == ${OWNER};
          }
      }
    `,
    calls: [
      { functionName: "isOwner", args: [OWNER] },
      { functionName: "isOwner", args: ["0x0000000000000000000000000000000000000001"] },
    ],
  },
  "hex literals and address literals: notHex": {
    ts: HEX,
    lens: "NotHexLens",
    solidity: `
      contract NotHexLens {
          function notHex() external view returns (string memory, string memory, string memory) {
              return ("0x123", "0xzz", "0X12");
          }
      }
    `,
    calls: [{ functionName: "notHex" }],
  },
};

describePairs("literals", pairs);

describe("literals: what is printed", () => {
  const printedIn = async (snippet: string) => {
    const built = await buildSnippet(snippet);
    return (name: string) => built.lenses.find((lens) => lens.resolved.name === name)?.printed.solidity;
  };

  it("is the literal respelled, with nothing computed", async () => {
    const printed = await printedIn(INTEGERS);
    expect(printed("DecimalLens")).toContain("return ((x + 0) + 7) + 1000000;");
    expect(printed("SeparatedLens")).toContain("return (60000, 1000000, 0xffff);");
    expect(printed("HexadecimalLens")).toContain("return (0x1f, 0xDEADbeef, 0x0a, 0x00ff);");
    expect(printed("ExactLens")).toContain("return (7 / 2) * 2;");
  });

  it("is an escape for every character Solidity does not take raw", async () => {
    const printed = await printedIn(STRINGS);
    expect(printed("ControlLens")).toContain(String.raw`return "tab\x09here\x0anew line\x0d\x00\x01\x1f\x7f end";`);
    expect(printed("EscapedLens")).toContain(String.raw`"a \"quoted\" word and a back\\slash"`);
    expect(printed("LineBreaksLens")).toContain(String.raw`unicode"next\u0085line\u2028separator\u2029paragraph ✓"`);
    expect(printed("AstralLens")).toContain('unicode"日本語 and 😀 and 😀"');
  });
});

describe("literals: rejections", () => {
  const lens = (body: string, returns = "uint256") => `${IMPORTS}
export const Lens = lens({
  f(x: uint256): ${returns} {
    ${body}
  },
});
`;

  it("an octal literal", async () => {
    const code = lens("return x + 0o17n;");
    await expectRejection(code, {
      message: "an integer literal is written in decimal or in hexadecimal",
      ...positionIn(code, "0o17n"),
    });
  });

  it("a binary literal", async () => {
    const code = lens("return x + 0b101n;");
    await expectRejection(code, {
      message: "an integer literal is written in decimal or in hexadecimal",
      ...positionIn(code, "0b101n"),
    });
  });

  it("a literal with an exponent", async () => {
    const code = lens("return x + 1e3;");
    await expectRejection(code, {
      message: "an integer literal is written in decimal or in hexadecimal",
      ...positionIn(code, "1e3"),
    });
  });

  it("a literal with an exponent that is not a safe integer", async () => {
    const code = lens("return x + 1e18;");
    await expectRejection(code, {
      message: "this Number literal is not a safe integer",
      ...positionIn(code, "1e18"),
    });
  });

  it("a literal with a fraction", async () => {
    const code = lens("return x + 1.5;");
    await expectRejection(code, {
      message: "this Number literal is not a safe integer",
      ...positionIn(code, "1.5"),
    });
  });

  it("null", async () => {
    const code = lens("return x + null;");
    await expectRejection(code, { message: "a lens has no such literal", ...positionIn(code, "null") });
  });

  it("a regular expression", async () => {
    const code = lens("return x + /x/;");
    await expectRejection(code, { message: "a lens has no such literal", ...positionIn(code, "/x/") });
  });

  it("a template literal", async () => {
    const code = lens("return `text`;", "string");
    await expectRejection(code, {
      message: "cannot contain this expression (TemplateLiteral)",
      ...positionIn(code, "`text`"),
    });
  });

  it("a string that holds half of a surrogate pair", async () => {
    const code = lens(String.raw`return "broken \ud83d";`, "string");
    await expectRejection(code, {
      message: "a string literal is well-formed Unicode",
      ...positionIn(code, '"broken'),
    });
  });

  it("a local declared from a hex literal has no type to copy", async () => {
    const code = lens('const selector = "0x313ce567";\n    return x;');
    await expectRejection(code, { message: "name the type with a conversion", ...positionIn(code, '"0x313ce567"') });
  });

  it("solc checks the checksum of an address literal, at the TypeScript position", async () => {
    const code = lens('return "0x52908400098527886e0f7030069857d2e4169ee7";', "address");
    await expectRejection(code, {
      message: "This looks like an address but has an invalid checksum.",
      ...positionIn(code, '"0x5290'),
      source: "solc",
    });
  });

  it("solc reports an error that follows a unicode literal at the right column", async () => {
    const code = lens('const text = "日本語 😀"; const narrow = uint8(1n); narrow = x;\n    return x;');
    await expectRejection(code, {
      message: "Type uint256 is not implicitly convertible to expected type uint8.",
      ...positionIn(code, "x;\n"),
      source: "solc",
    });
  });
});
