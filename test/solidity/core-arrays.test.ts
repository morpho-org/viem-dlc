/**
 * Arrays and data locations: `array<T>` parameters and return values, `[T]` types elsewhere, indexing,
 * `.length`, `array(T, n)`, and where a reference type lives. A reference-type parameter of a lens
 * method is `calldata` and everything else is `memory`.
 */
import { describe, expect, it } from "vitest";

import { requireAnvil } from "./helpers/anvil.js";
import { describePairs, type ExecutedPair, IMPORTS, MAX_UINT256, useEvm } from "./helpers/core.js";
import {
  buildSnippet,
  compilePair,
  expectRejection,
  expectSameAst,
  expectSameExecution,
  positionIn,
} from "./helpers/harness.js";

const ALICE = "0x00000000000000000000000000000000000A11cE";
const BOB = "0x0000000000000000000000000000000000000B0b";
const WORD = `0x${"11".repeat(32)}`;

const ARRAYS = `${IMPORTS}
      class Basket extends Struct({ owner: address, amounts: [uint256], tags: [bytes32] }) {}
      class Summary extends Struct({ sum: uint256, count: uint256, largest: uint256, doubled: [uint256] }) {}

      // A helper's array is in memory. An index held in a bigint goes through Number.
      const total = internal(pure([uint256]).returns(uint256), (xs) => {
        let sum = 0n;
        for (let i = 0n; i < xs.length; i++) sum += xs[Number(i)]!;
        return sum;
      });

      export const SummarizeLens = lens({
        summarize(basket: Basket): Summary {
          const o = new Summary();
          const amounts = basket.amounts;
          const count = amounts.length;
          o.count = count;
          o.sum = total(amounts);
          o.doubled = array(uint256, count);
          for (let i = 0; i < count; i++) {
            const amount = amounts[i]!;
            if (amount > o.largest) o.largest = amount;
            o.doubled[i] = amount * 2n;
          }
          return o;
        },
      });

      // An index is any expression, and Number and BigInt print as their argument.
      export const PickLens = lens({
        pick(xs: array<uint256>, i: uint256): uint256 {
          const first = xs[0]!;
          const picked = xs[Number(i)]!;
          const next = xs[Number(i + 1n)]!;
          return first + picked + next + BigInt(xs.length) * 2n;
        },
      });

      export const LastLens = lens({
        last(xs: array<uint256>): uint256 {
          return xs[xs.length - 1]!;
        },
      });

      // An array of arrays, and a row copied to memory as a local.
      export const RowSumsLens = lens({
        rowSums(rows: array<array<uint256>>): array<uint256> {
          const sums = array(uint256, rows.length);
          for (let i = 0; i < rows.length; i++) {
            const row = rows[i]!;
            sums[i] = total(row) + rows[i]![0]!;
          }
          return sums;
        },
      });

      // An array of structs, and a struct copied to memory as a local.
      export const OwnersLens = lens({
        owners(baskets: array<Basket>): array<address> {
          const out = array(address, baskets.length);
          for (let i = 0n; i < baskets.length; i++) {
            const basket = baskets[Number(i)]!;
            out[Number(i)] = basket.owner;
          }
          return out;
        },
      });

      export const TriangleLens = lens({
        triangle(n: uint256): array<array<uint256>> {
          const rows = array([uint256], n);
          for (let i = 0n; i < n; i++) {
            rows[Number(i)] = array(uint256, i + 1n);
            rows[Number(i)]![Number(i)] = i;
          }
          return rows;
        },
      });

      export const FreshLens = lens({
        fresh(n: uint256): array<Basket> {
          const baskets = array(Basket, n);
          if (n > 0n) baskets[0]!.amounts = array(uint256, n);
          return baskets;
        },
      });

      // An array of arrays of structs, in and out.
      export const GridLens = lens({
        grid(cells: array<array<Basket>>): array<array<address>> {
          const out = array([address], cells.length);
          for (let i = 0; i < cells.length; i++) {
            const row = cells[i]!;
            out[i] = array(address, row.length);
            for (let j = 0; j < row.length; j++) out[i]![j] = cells[i]![j]!.owner;
          }
          return out;
        },
      });
    `;

const BASKET = `
      struct Basket {
          address owner;
          uint256[] amounts;
          bytes32[] tags;
      }
`;
const TOTAL = `
          function total(uint256[] memory xs) internal pure returns (uint256) {
              uint256 sum = 0;
              for (uint256 i = 0; i < xs.length; i++) sum += xs[i];
              return sum;
          }`;

const LOCATIONS = `${IMPORTS}
      class Note extends Struct({ title: string, body: bytes, marks: [uint8] }) {}

      // Helper parameters and return values are in memory, so the calldata they are given is copied.
      const pickTitle = internal(pure(Note, string, bool).returns(string), (note, other, own) =>
        own ? note.title : other,
      );
      const marksOf = internal(pure(Note).returns([uint8]), (note) => note.marks);

      // Every reference type as a parameter, as a local and as a return value.
      export const EchoLens = lens({
        echo(data: bytes, text: string, marks: array<uint8>, note: Note): [bytes, string, array<uint8>, Note] {
          const dataCopy = data;
          const textCopy = text;
          const marksCopy = marks;
          const noteCopy = note;
          return [dataCopy, textCopy, marksCopy, noteCopy];
        },
      });

      export const TitleLens = lens({
        title(note: Note, other: string, own: bool): string {
          return pickTitle(note, other, own);
        },
      });

      export const MarksLens = lens({
        marks(notes: array<Note>, i: uint256): array<uint8> {
          const found = marksOf(notes[Number(i)]!);
          return found;
        },
      });

      // A value type has no location, wherever it is.
      export const ScalarLens = lens({
        scalar(n: uint256, who: address, flag: bool, word: bytes32, selector: bytes4): [bytes4, bytes32, bool, address, uint256] {
          const m = n;
          return [selector, word, flag, who, m];
        },
      });
    `;

const NOTE = `
      struct Note {
          string title;
          bytes body;
          uint8[] marks;
      }
`;

const pairs: Record<string, ExecutedPair> = {
  "array types, indexing, length and array(T, n): summarize": {
    ts: ARRAYS,
    lens: "SummarizeLens",
    solidity: `${BASKET}
      struct Summary {
          uint256 sum;
          uint256 count;
          uint256 largest;
          uint256[] doubled;
      }

      contract SummarizeLens {
          function summarize(Basket calldata basket) external view returns (Summary memory) {
              Summary memory o;
              uint256[] memory amounts = basket.amounts;
              uint256 count = amounts.length;
              o.count = count;
              o.sum = total(amounts);
              o.doubled = new uint256[](count);
              for (uint256 i = 0; i < count; i++) {
                  uint256 amount = amounts[i];
                  if (amount > o.largest) o.largest = amount;
                  o.doubled[i] = amount * 2;
              }
              return o;
          }
${TOTAL}
      }
    `,
    calls: [
      { functionName: "summarize", args: [{ owner: ALICE, amounts: [3n, 9n, 4n], tags: [] }] },
      { functionName: "summarize", args: [{ owner: ALICE, amounts: [], tags: [WORD] }] },
      { functionName: "summarize", args: [{ owner: ALICE, amounts: [MAX_UINT256], tags: [] }], reverts: true },
    ],
  },
  "array types, indexing, length and array(T, n): pick": {
    ts: ARRAYS,
    lens: "PickLens",
    solidity: `
      contract PickLens {
          function pick(uint256[] calldata xs, uint256 i) external view returns (uint256) {
              uint256 first = xs[0];
              uint256 picked = xs[i];
              uint256 next = xs[i + 1];
              return first + picked + next + xs.length * 2;
          }
      }
    `,
    calls: [
      { functionName: "pick", args: [[5n, 6n, 7n], 1n] },
      // The index is past the end: Panic(0x32), from the same read on both sides.
      { functionName: "pick", args: [[5n, 6n, 7n], 2n], reverts: true },
      { functionName: "pick", args: [[], 0n], reverts: true },
    ],
  },
  "array types, indexing, length and array(T, n): last": {
    ts: ARRAYS,
    lens: "LastLens",
    solidity: `
      contract LastLens {
          function last(uint256[] calldata xs) external view returns (uint256) {
              return xs[xs.length - 1];
          }
      }
    `,
    calls: [
      { functionName: "last", args: [[1n, 2n, 3n]] },
      { functionName: "last", args: [[]], reverts: true },
    ],
  },
  "array types, indexing, length and array(T, n): rowSums": {
    ts: ARRAYS,
    lens: "RowSumsLens",
    solidity: `
      contract RowSumsLens {
          function rowSums(uint256[][] calldata rows) external view returns (uint256[] memory) {
              uint256[] memory sums = new uint256[](rows.length);
              for (uint256 i = 0; i < rows.length; i++) {
                  uint256[] memory row = rows[i];
                  sums[i] = total(row) + rows[i][0];
              }
              return sums;
          }
${TOTAL}
      }
    `,
    calls: [
      { functionName: "rowSums", args: [[[1n, 2n], [3n], [4n, 5n, 6n]]] },
      { functionName: "rowSums", args: [[[1n], []]], reverts: true },
    ],
  },
  "array types, indexing, length and array(T, n): owners": {
    ts: ARRAYS,
    lens: "OwnersLens",
    solidity: `${BASKET}
      contract OwnersLens {
          function owners(Basket[] calldata baskets) external view returns (address[] memory) {
              address[] memory out = new address[](baskets.length);
              for (uint256 i = 0; i < baskets.length; i++) {
                  Basket memory basket = baskets[i];
                  out[i] = basket.owner;
              }
              return out;
          }
      }
    `,
    calls: [
      {
        functionName: "owners",
        args: [
          [
            { owner: ALICE, amounts: [1n], tags: [] },
            { owner: BOB, amounts: [], tags: [] },
          ],
        ],
      },
    ],
  },
  "array types, indexing, length and array(T, n): triangle": {
    ts: ARRAYS,
    lens: "TriangleLens",
    solidity: `
      contract TriangleLens {
          function triangle(uint256 n) external view returns (uint256[][] memory) {
              uint256[][] memory rows = new uint256[][](n);
              for (uint256 i = 0; i < n; i++) {
                  rows[i] = new uint256[](i + 1);
                  rows[i][i] = i;
              }
              return rows;
          }
      }
    `,
    calls: [
      { functionName: "triangle", args: [0n] },
      { functionName: "triangle", args: [4n] },
    ],
  },
  "array types, indexing, length and array(T, n): fresh": {
    ts: ARRAYS,
    lens: "FreshLens",
    solidity: `${BASKET}
      contract FreshLens {
          function fresh(uint256 n) external view returns (Basket[] memory) {
              Basket[] memory baskets = new Basket[](n);
              if (n > 0) baskets[0].amounts = new uint256[](n);
              return baskets;
          }
      }
    `,
    calls: [
      { functionName: "fresh", args: [0n] },
      { functionName: "fresh", args: [3n] },
      // More memory than a call can pay for: Panic(0x41).
      { functionName: "fresh", args: [MAX_UINT256], reverts: true },
    ],
  },
  "array types, indexing, length and array(T, n): grid": {
    ts: ARRAYS,
    lens: "GridLens",
    solidity: `${BASKET}
      contract GridLens {
          function grid(Basket[][] calldata cells) external view returns (address[][] memory) {
              address[][] memory out = new address[][](cells.length);
              for (uint256 i = 0; i < cells.length; i++) {
                  Basket[] memory row = cells[i];
                  out[i] = new address[](row.length);
                  for (uint256 j = 0; j < row.length; j++) out[i][j] = cells[i][j].owner;
              }
              return out;
          }
      }
    `,
    calls: [
      { functionName: "grid", args: [[]] },
      {
        functionName: "grid",
        args: [
          [
            [
              { owner: ALICE, amounts: [1n, 2n], tags: [WORD] },
              { owner: BOB, amounts: [], tags: [] },
            ],
            [],
            [{ owner: BOB, amounts: [MAX_UINT256], tags: [] }],
          ],
        ],
      },
    ],
  },
  "calldata for a reference-type parameter of a lens method, memory everywhere else: echo": {
    ts: LOCATIONS,
    lens: "EchoLens",
    solidity: `${NOTE}
      contract EchoLens {
          function echo(bytes calldata data, string calldata text, uint8[] calldata marks, Note calldata note)
              external
              view
              returns (bytes memory, string memory, uint8[] memory, Note memory)
          {
              bytes memory dataCopy = data;
              string memory textCopy = text;
              uint8[] memory marksCopy = marks;
              Note memory noteCopy = note;
              return (dataCopy, textCopy, marksCopy, noteCopy);
          }
      }
    `,
    calls: [
      {
        functionName: "echo",
        args: ["0xdeadbeef", "some text", [1, 2, 3], { title: "a title", body: "0x00ff", marks: [7] }],
      },
      { functionName: "echo", args: ["0x", "", [], { title: "", body: "0x", marks: [] }] },
    ],
  },
  "calldata for a reference-type parameter of a lens method, memory everywhere else: title": {
    ts: LOCATIONS,
    lens: "TitleLens",
    solidity: `${NOTE}
      contract TitleLens {
          function title(Note calldata note, string calldata other, bool own) external view returns (string memory) {
              return pickTitle(note, other, own);
          }

          function pickTitle(Note memory note, string memory other, bool own) internal pure returns (string memory) {
              return own ? note.title : other;
          }
      }
    `,
    calls: [
      { functionName: "title", args: [{ title: "own", body: "0x", marks: [] }, "other", true] },
      { functionName: "title", args: [{ title: "own", body: "0x", marks: [] }, "other", false] },
    ],
  },
  "calldata for a reference-type parameter of a lens method, memory everywhere else: marks": {
    ts: LOCATIONS,
    lens: "MarksLens",
    solidity: `${NOTE}
      contract MarksLens {
          function marks(Note[] calldata notes, uint256 i) external view returns (uint8[] memory) {
              uint8[] memory found = marksOf(notes[i]);
              return found;
          }

          function marksOf(Note memory note) internal pure returns (uint8[] memory) {
              return note.marks;
          }
      }
    `,
    calls: [
      { functionName: "marks", args: [[{ title: "t", body: "0x01", marks: [4, 5] }], 0n] },
      { functionName: "marks", args: [[{ title: "t", body: "0x01", marks: [4, 5] }], 1n], reverts: true },
    ],
  },
  "calldata for a reference-type parameter of a lens method, memory everywhere else: scalar": {
    ts: LOCATIONS,
    lens: "ScalarLens",
    solidity: `
      contract ScalarLens {
          function scalar(uint256 n, address who, bool flag, bytes32 word, bytes4 selector)
              external
              view
              returns (bytes4, bytes32, bool, address, uint256)
          {
              uint256 m = n;
              return (selector, word, flag, who, m);
          }
      }
    `,
    calls: [{ functionName: "scalar", args: [1n, ALICE, true, WORD, "0x01020304"] }],
  },
};

describePairs("arrays and data locations", pairs);

describe("a named return parameter is a local and a return", () => {
  const ts = `${IMPORTS}
    class Stats extends Struct({ count: uint256, sum: uint256, squares: [uint256] }) {}

    export const StatsLens = lens({
      stats(xs: array<uint256>): Stats {
        const o = new Stats();
        o.count = xs.length;
        o.squares = array(uint256, xs.length);
        for (let i = 0; i < xs.length; i++) {
          o.sum += xs[i]!;
          o.squares[i] = xs[i]! * xs[i]!;
        }
        return o;
      },
    });

    export const SquaresLens = lens({
      squares(n: uint256): array<uint256> {
        const out = array(uint256, n);
        for (let i = 0n; i < n; i++) out[Number(i)] = i * i;
        return out;
      },
    });

    export const SumLens = lens({
      sum(xs: array<uint256>): uint256 {
        let total = 0n;
        for (let i = 0; i < xs.length; i++) total += xs[i]!;
        return total;
      },
    });
  `;
  const stats = `
    struct Stats {
        uint256 count;
        uint256 sum;
        uint256[] squares;
    }
  `;
  // What each lens prints as: each named return parameter is a local, and the function ends on a return.
  const written = {
    StatsLens: `${stats}
    contract StatsLens {
        function stats(uint256[] calldata xs) external view returns (Stats memory) {
            Stats memory o;
            o.count = xs.length;
            o.squares = new uint256[](xs.length);
            for (uint256 i = 0; i < xs.length; i++) {
                o.sum += xs[i];
                o.squares[i] = xs[i] * xs[i];
            }
            return o;
        }
    }
  `,
    SquaresLens: `
    contract SquaresLens {
        function squares(uint256 n) external view returns (uint256[] memory) {
            uint256[] memory out = new uint256[](n);
            for (uint256 i = 0; i < n; i++) out[i] = i * i;
            return out;
        }
    }
  `,
    SumLens: `
    contract SumLens {
        function sum(uint256[] calldata xs) external view returns (uint256) {
            uint256 total = 0;
            for (uint256 i = 0; i < xs.length; i++) total += xs[i];
            return total;
        }
    }
  `,
  };
  // The same lenses written with named return parameters, which the syntax has no form for.
  const named = {
    StatsLens: `${stats}
    contract StatsLens {
        function stats(uint256[] calldata xs) external view returns (Stats memory o) {
            o.count = xs.length;
            o.squares = new uint256[](xs.length);
            for (uint256 i = 0; i < xs.length; i++) {
                o.sum += xs[i];
                o.squares[i] = xs[i] * xs[i];
            }
        }
    }
  `,
    SquaresLens: `
    contract SquaresLens {
        function squares(uint256 n) external view returns (uint256[] memory out) {
            out = new uint256[](n);
            for (uint256 i = 0; i < n; i++) out[i] = i * i;
        }
    }
  `,
    SumLens: `
    contract SumLens {
        function sum(uint256[] calldata xs) external view returns (uint256 total) {
            for (uint256 i = 0; i < xs.length; i++) total += xs[i];
        }
    }
  `,
  };
  const calls = {
    StatsLens: [
      { functionName: "stats", args: [[1n, 2n, 3n]] },
      { functionName: "stats", args: [[]] },
      { functionName: "stats", args: [[2n ** 128n]] },
    ],
    SquaresLens: [
      { functionName: "squares", args: [5n] },
      { functionName: "squares", args: [0n] },
    ],
    SumLens: [
      { functionName: "sum", args: [[4n, 5n]] },
      { functionName: "sum", args: [[MAX_UINT256, 1n]] },
    ],
  };
  const lenses = ["StatsLens", "SquaresLens", "SumLens"] as const;
  const evm = useEvm();

  it("the printed Solidity is the local and the return", async () => {
    for (const lens of lenses) expectSameAst(await compilePair({ ts, lens, solidity: written[lens] }));
  });

  it.skipIf(!requireAnvil())("and it gives the bytes the named return parameters give", async () => {
    const outcomes = [];
    for (const lens of lenses)
      outcomes.push(
        ...(await expectSameExecution(evm(), await compilePair({ ts, lens, solidity: named[lens] }), calls[lens])),
      );
    expect(outcomes.map((outcome) => outcome.status)).toEqual([
      "success",
      "success",
      "revert",
      "success",
      "success",
      "success",
      "revert",
    ]);
  });
});

describe("arrays: what is printed", () => {
  it("Number and BigInt print as their argument, parenthesized where an operator needs it", async () => {
    const built = await buildSnippet(`${IMPORTS}
      export const Lens = lens({
        f(xs: array<uint256>, i: uint256): uint256 {
          return xs[Number(i + 1n)]! * BigInt(Number(i) + xs.length) + Number(BigInt(i));
        },
      });
    `);
    expect(built.lenses[0]?.printed.solidity).toContain("return (xs[i + 1] * (i + xs.length)) + i;");
  });

  it("a local declared through Number or BigInt takes the type of the argument", async () => {
    const built = await buildSnippet(`${IMPORTS}
      export const Lens = lens({
        f(xs: array<uint128>, i: uint64): uint256 {
          const count = BigInt(xs.length);
          const at = Number(i);
          const picked = xs[Number(at)]!;
          return picked + count;
        },
      });
    `);
    const solidity = built.lenses[0]?.printed.solidity;
    expect(solidity).toContain("uint256 count = xs.length;");
    expect(solidity).toContain("uint64 at = i;");
    expect(solidity).toContain("uint128 picked = xs[at];");
  });
});

describe("arrays: rejections", () => {
  const lens = (body: string) => `${IMPORTS}
export const Lens = lens({
  f(xs: array<uint256>, data: bytes): uint256 {
    ${body}
  },
});
`;

  it("array(T, n) takes a type and a length", async () => {
    const code = lens("const out = array(uint256);\n    return out.length;");
    await expectRejection(code, {
      message: "an array is made with array(T, n)",
      ...positionIn(code, "array(uint256)"),
    });
  });

  it("array(T, n) takes nothing after the length", async () => {
    const code = lens("xs = array(uint256, 1n, 2n);\n    return xs.length;");
    await expectRejection(code, { message: "an array is made with array(T, n)", ...positionIn(code, "array(") });
  });

  it("array(T, n) does not spread its arguments", async () => {
    const code = lens("xs = array(uint256, ...xs);\n    return xs.length;");
    await expectRejection(code, { message: "an array is made with array(T, n)", ...positionIn(code, "array(") });
  });

  it("the first argument of array(T, n) is a type", async () => {
    const code = lens("const out = array(xs, 1n);\n    return out.length;");
    await expectRejection(code, { message: "this is not a type", ...positionIn(code, "xs, 1n") });
  });

  it("a helper is not a type", async () => {
    const code = `${IMPORTS}
const one = internal(pure().returns(uint256), () => 1n);
export const Lens = lens({
  f(): uint256 {
    const out = array(one, 1n);
    return out.length;
  },
});
`;
    await expectRejection(code, { message: "this is not a type", ...positionIn(code, "one, 1n") });
  });

  it("an array type names one element type", async () => {
    const code = lens("const out = array([uint256, uint128], 1n);\n    return out.length;");
    await expectRejection(code, {
      message: "an array type is written [T], with one element type",
      ...positionIn(code, "[uint256, uint128]"),
    });
  });

  it("Number takes one argument", async () => {
    const code = lens("return xs[Number()]!;");
    await expectRejection(code, { message: "Number(x) takes one argument", ...positionIn(code, "Number()") });
  });

  it("BigInt takes one argument", async () => {
    const code = lens("return BigInt(xs.length, 2n);");
    await expectRejection(code, { message: "BigInt(x) takes one argument", ...positionIn(code, "BigInt(") });
  });

  it("Number does not spread its argument", async () => {
    const code = lens("return xs[Number(...xs)]!;");
    await expectRejection(code, { message: "Number(x) takes one argument", ...positionIn(code, "Number(") });
  });

  it("Number is not a value", async () => {
    const code = lens("return xs[0]! + Number;");
    await expectRejection(code, { message: "Number is written as a call", ...positionIn(code, "Number;") });
  });

  it("Number alone is not a statement", async () => {
    const code = lens("Number(xs[0]!);\n    return 1n;");
    await expectRejection(code, { message: "this expression is not a statement", ...positionIn(code, "xs[0]!);") });
  });

  it("arithmetic on an element has no type to copy", async () => {
    const code = lens("const y = xs[0]! + 1n;\n    return y;");
    await expectRejection(code, { message: "name the type with a conversion", ...positionIn(code, "xs[0]! + 1n") });
  });

  it("an element of bytes has no type to copy", async () => {
    const code = lens("const y = data[0]!;\n    return uint256(uint8(y));");
    await expectRejection(code, { message: "name the type with a conversion", ...positionIn(code, "data[0]") });
  });

  it("an array has no member but length", async () => {
    const code = lens("const y = xs.size;\n    return y;");
    await expectRejection(code, { message: "name the type with a conversion", ...positionIn(code, "xs.size") });
  });

  it("solc checks an index, at the TypeScript position", async () => {
    const code = lens("return xs[data]!;");
    await expectRejection(code, {
      message: "Type bytes calldata is not implicitly convertible to expected type uint256.",
      ...positionIn(code, "data]"),
      source: "solc",
    });
  });
});
