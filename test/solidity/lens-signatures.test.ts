/**
 * What a lens method declares beyond one value of an elementary type or a struct: arrays, several
 * return values, and a try around a call of another lens.
 *
 * - `array<T>` annotates an array of T, the type `array(T, n)` makes. A JavaScript array type is refused.
 * - A tuple return type, `[T, U]`, is several return values, and `return [a, b]` returns them; `void` is none.
 * - `try { … }` around a call of another lens is an external self-call, `try this.f(…)`, and the method
 *   of that lens is a public function of the caller.
 */
import { describe, expect, it } from "vitest";

import { describePairs } from "./helpers/core.js";
import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const HEAD = `import {
  address, array, bool, internal, lens, pure, require, Struct, uint8, uint256,
} from "@morpho-org/viem-dlc/solidity";

class Pair extends Struct({ a: uint256, b: uint256 }) {}
`;

const DIV_MOD = `export const divMod = lens({
  divMod(a: uint256, b: uint256): [uint256, uint256] {
    return [a / b, a % b];
  },
});
`;

const POSITIVE = `export const positive = lens({
  positive(x: uint256): uint256 {
    require(x > 0n, "zero");
    return x;
  },
});
`;

const VALIDATE = `export const validate = lens({
  validate(x: uint256): void {
    require(x > 0n, "zero");
  },
});
`;

describePairs("a lens method with arrays, several return values and a try on another lens", {
  "array<T> parameters, nested and of structs, and a tuple return": {
    ts: `${HEAD}
export const Summed = lens({
  sum(xs: array<uint8>, pairs: array<array<Pair>>): [uint256, uint256, bool] {
    let total = 0n;
    for (let i = 0n; i < xs.length; i++) total += xs[Number(i)]!;
    let count = 0n;
    for (let i = 0n; i < pairs.length; i++) count += pairs[Number(i)]!.length;
    return [total, count, total > count];
  },
});
`,
    solidity: `
      struct Pair {
          uint256 a;
          uint256 b;
      }

      contract Summed {
          function sum(uint8[] calldata xs, Pair[][] calldata pairs) external view returns (uint256, uint256, bool) {
              uint256 total = 0;
              for (uint256 i = 0; i < xs.length; i++)
                  total += xs[i];
              uint256 count = 0;
              for (uint256 i = 0; i < pairs.length; i++)
                  count += pairs[i].length;
              return (total, count, total > count);
          }
      }
    `,
    calls: [
      {
        functionName: "sum",
        args: [
          [1, 2, 255],
          [
            [{ a: 1n, b: 2n }],
            [],
            [
              { a: 3n, b: 4n },
              { a: 5n, b: 6n },
            ],
          ],
        ],
      },
      { functionName: "sum", args: [[], []] },
    ],
  },
  "an array returned, and a tuple of another lens destructured": {
    ts: `${HEAD}${DIV_MOD}
export const Split = lens({
  split(x: uint256, by: uint256): array<uint256> {
    const [q, r] = divMod(x, by);
    const parts = array(uint256, 2n);
    parts[0] = q;
    parts[1] = r;
    return parts;
  },
});
`,
    lens: "Split",
    solidity: `
      contract Split {
          function split(uint256 x, uint256 by) external view returns (uint256[] memory) {
              (uint256 q, uint256 r) = divMod(x, by);
              uint256[] memory parts = new uint256[](2);
              parts[0] = q;
              parts[1] = r;
              return parts;
          }

          function divMod(uint256 a, uint256 b) internal view returns (uint256, uint256) {
              return (a / b, a % b);
          }
      }
    `,
    calls: [
      { functionName: "split", args: [17n, 5n] },
      { functionName: "split", args: [17n, 0n], reverts: true },
    ],
  },
  "a try on another lens, assigned and bare, and the same lens called outside the try": {
    ts: `${HEAD}${POSITIVE}
export const Checked = lens({
  checked(x: uint256): [uint256, bool] {
    let value = 0n;
    let ok = true;
    try {
      value = positive(x);
    } catch {
      ok = false;
    }
    try {
      positive(x);
    } catch {}
    if (ok) value += positive(value);
    return [value, ok];
  },
});
`,
    lens: "Checked",
    solidity: `
      contract Checked {
          function checked(uint256 x) external view returns (uint256, bool) {
              uint256 value = 0;
              bool ok = true;
              try this.positive(x) returns (uint256 r) {
                  value = r;
              } catch {
                  ok = false;
              }
              try this.positive(x) {} catch {}
              if (ok)
                  value += positive(value);
              return (value, ok);
          }

          function positive(uint256 x) public view returns (uint256) {
              require(x > 0, "zero");
              return x;
          }
      }
    `,
    calls: [
      { functionName: "checked", args: [4n] },
      { functionName: "checked", args: [0n] },
      { functionName: "positive", args: [0n], reverts: true },
    ],
  },
  "a lens that returns nothing, and another that calls it in a try and outside one": {
    ts: `${HEAD}${VALIDATE}
export const Valid = lens({
  valid(x: uint256): bool {
    try {
      validate(x);
    } catch {
      return false;
    }
    validate(x + 1n);
    return true;
  },
});
`,
    lens: "Valid",
    solidity: `
      contract Valid {
          function valid(uint256 x) external view returns (bool) {
              try this.validate(x) {} catch {
                  return false;
              }
              validate(x + 1);
              return true;
          }

          function validate(uint256 x) public view {
              require(x > 0, "zero");
          }
      }
    `,
    calls: [
      { functionName: "valid", args: [3n] },
      { functionName: "valid", args: [0n] },
      { functionName: "validate", args: [0n], reverts: true },
    ],
  },
  "a lens that returns nothing, read on its own": {
    ts: `${HEAD}${VALIDATE}`,
    solidity: `
      contract validateLens {
          function validate(uint256 x) external view {
              require(x > 0, "zero");
          }
      }
    `,
    calls: [
      { functionName: "validate", args: [1n] },
      { functionName: "validate", args: [0n], reverts: true },
    ],
  },
});

describe("a try on another lens", () => {
  it("makes the method public, so the caller's ABI holds its selector too", async () => {
    const built = await buildSnippet({
      "lens.ts": `${HEAD}${POSITIVE}
export const Checked = lens({
  checked(x: uint256): bool {
    try {
      positive(x);
    } catch {
      return false;
    }
    return true;
  },
});
export const Plain = lens({
  plain(x: uint256): uint256 {
    return positive(x);
  },
});
`,
    });
    const functions = (name: string) =>
      built.lenses
        .find((lens) => lens.resolved.name === name)
        ?.artifact.abi.flatMap((entry) => (entry.type === "function" ? [entry.name] : []))
        .sort();
    expect(functions("Checked")).toEqual(["checked", "positive"]);
    expect(functions("Plain")).toEqual(["plain"]);
  });
});

describe("what a lens method cannot declare is refused where it is written", () => {
  const lensWith = (signature: string, body = "return x;") =>
    `${HEAD}\nexport const made = lens({\n  f${signature} {\n    ${body}\n  },\n});\n`;
  const reject = (cases: readonly (readonly [name: string, code: string, at: string, message: string])[]) => {
    for (const [name, code, at, message] of cases)
      it(name, async () => {
        await expectRejection(code, { message, ...positionIn(code, at) });
      });
  };
  reject([
    [
      "a JavaScript array type",
      lensWith("(x: uint8[]): uint8", "return x[0]!;"),
      "uint8[]",
      "uint8[] is a JavaScript array, which a lens has none of: an array of T is annotated array<T>",
    ],
    [
      "array without its element type",
      lensWith("(x: array): uint8"),
      "array)",
      "an array is annotated array<T>, with one element type",
    ],
    [
      "array with two type arguments",
      lensWith("(x: array<uint8, uint8>): uint8"),
      "array<uint8, uint8>",
      "an array is annotated array<T>, with one element type",
    ],
    [
      "an array of a type with no width",
      lensWith("(x: array<bigint>): uint8"),
      "bigint>",
      "bigint has no width, so it names no Solidity type",
    ],
    [
      "another generic type",
      lensWith("(x: Promise<uint8>): uint8"),
      "Promise<uint8>",
      "this annotation names no type a lens method can declare",
    ],
    [
      "a tuple of one return value",
      lensWith("(x: uint8): [uint8]", "return [x];"),
      "[uint8]",
      "several return values are annotated as a tuple of two or more, such as [uint256, bool]; one value is annotated without the brackets",
    ],
    [
      "a tuple parameter",
      lensWith("(x: [uint8, uint8]): uint8", "return x[0];"),
      "[uint8, uint8]",
      "this annotation names no type a lens method can declare",
    ],
    [
      "a labeled tuple return",
      lensWith("(x: uint8): [a: uint8, b: uint8]", "return [x, x];"),
      "a: uint8",
      "this annotation names no type a lens method can declare",
    ],
  ]);

  it("a try on an internal(…) helper, which has no external form", async () => {
    const code = `${HEAD}
const twice = internal(pure(uint256).returns(uint256), (x) => x * 2n);
export const made = lens({
  f(x: uint256): uint256 {
    try {
      x = twice(x);
    } catch {}
    return x;
  },
});
`;
    await expectRejection(code, {
      message:
        "the block of a try holds one external call or one call of another lens, bare or assigned: try { x = feed.f(a) } catch { … }, with no finally",
      ...positionIn(code, "{\n      x = twice"),
    });
  });

  it("this in an internal(…) helper", async () => {
    const code = `${HEAD}
const twice = internal(pure(uint256).returns(uint256), function (x) {
  return this.f(x);
});
export const made = lens({
  f(x: uint256): uint256 {
    return twice(x);
  },
});
`;
    await expectRejection(code, {
      message:
        "a lens has no this: it calls another lens by its name, and a try around that call makes it an external call",
      ...positionIn(code, "this.f"),
    });
  });
});
