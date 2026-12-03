/**
 * The type of a local: the type its initializer already has in the source. One lens per row of the
 * rule, so each stays inside the EVM's stack.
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

const OWNER = "0x52908400098527886E0F7030069857D2E4169EE7";
const QUERY = { inner: { value: 7n, flags: [true, false] }, items: [10n, 20n], name: "a name", owner: OWNER };

const declarations = `
  const SCALE = 10n ** 6n;

  class Inner extends Struct({ value: uint64, flags: [bool] }) {}
  class Query extends Struct({ inner: Inner, items: [uint128], name: string, owner: address }) {}

  const half = internal(pure(uint128).returns(uint128), (x) => x / 2n);
`;
const structs = `
  struct Inner {
      uint64 value;
      bool[] flags;
  }

  struct Query {
      Inner inner;
      uint128[] items;
      string name;
      address owner;
  }
`;

const DECLARED = `${IMPORTS}${declarations}
      export const ValuesLens = lens({
        values(q: Query, x: uint128): [uint128, uint64, uint128, bool, uint256] {
          const fromParameter = x;
          const fromLocal = fromParameter;
          const fromPath = q.inner.value;
          const fromIndex = q.items[0]!;
          const fromNestedIndex = q.inner.flags[1]!;
          const fromLength = q.items.length;
          return [fromLocal, fromPath, fromIndex, fromNestedIndex, fromLength];
        },
      });

      // A reference type is copied with its type, and lives in memory.
      export const ReferencesLens = lens({
        references(q: Query): [Inner, array<uint128>, string, address, array<bool>] {
          const inner = q.inner;
          const items = q.items;
          const name = q.name;
          const whole = q;
          const flags = inner.flags;
          return [inner, items, name, whole.owner, flags];
        },
      });
`;

const NAMED_TYPES = `${IMPORTS}${declarations}
      export const CalledLens = lens({
        called(x: uint128): [uint128, uint64, address, int256, bytes32, bytes4] {
          const fromHelper = half(x);
          const narrowed = uint64(x);
          const nobody = address(0n);
          const negative = int256(-1n);
          const word = bytes32(uint256(x));
          const selector = bytes4("0x01020304");
          return [fromHelper, narrowed, nobody, negative, word, selector];
        },
      });

      export const BuiltLens = lens({
        built(value: uint64, n: uint256): [Inner, Inner, array<uint128>, array<array<address>>] {
          const zero = new Inner();
          const flags = array(bool, n);
          const filled = new Inner({ value, flags });
          const amounts = array(uint128, n);
          const table = array([address], n);
          return [zero, filled, amounts, table];
        },
      });
`;

const BOOLS = `${IMPORTS}
      export const OrderedLens = lens({
        ordered(x: uint256, y: uint256): [bool, bool, bool, bool] {
          const less = x < y;
          const atMost = x <= y;
          const more = x > y;
          const atLeast = x >= y;
          return [less, atMost, more, atLeast];
        },
      });

      // === is ==, and !== is !=.
      export const EqualLens = lens({
        equal(x: uint256, y: uint256): [bool, bool, bool, bool] {
          const same = x == y;
          const strictlySame = x === y;
          const different = x != y;
          const strictlyDifferent = x !== y;
          return [same, strictlySame, different, strictlyDifferent];
        },
      });

      export const LogicalLens = lens({
        logical(a: bool, b: bool): [bool, bool, bool] {
          const both = a && b;
          const either = a || b;
          const neither = !either;
          return [both, either, neither];
        },
      });
`;

const SCOPES = `${IMPORTS}${declarations}
      const divMod = internal(pure(uint64, uint64).returns(uint64, uint64), (x, y) => [x / y, x % y]);

      // Two locals in one statement, and one name with a different type in each of three blocks.
      export const ScopedLens = lens({
        scoped(x: uint64, flag: bool): [uint256, bool, uint64] {
          let total = 1n, seen = false;
          let last = x;
          if (flag) {
            const inBlock = x;
            const copy = inBlock;
            last = copy / 2n;
          } else {
            const inBlock = x > 3n;
            const copy = inBlock;
            seen = copy;
          }
          {
            const inBlock = SCALE;
            const copy = inBlock;
            total += copy;
          }
          return [total, seen, last];
        },
      });

      // A local declared from several values, and the local of a for loop, are copied the same way.
      export const CountedLens = lens({
        counted(x: uint64, y: uint64): [uint64, uint256] {
          const [quotient, remainder] = divMod(x, y);
          const q = quotient;
          let steps = 0n;
          for (let i = remainder; i > 0n; i--) {
            const step = i;
            steps += step;
          }
          const i = steps;
          return [q, i];
        },
      });
`;

const pairs: Record<string, ExecutedPair> = {
  "a parameter, a local, a field path, an index and a length: the declared type: values": {
    ts: DECLARED,
    lens: "ValuesLens",
    solidity: `${structs}
      contract ValuesLens {
          function values(Query calldata q, uint128 x) external view returns (uint128, uint64, uint128, bool, uint256) {
              uint128 fromParameter = x;
              uint128 fromLocal = fromParameter;
              uint64 fromPath = q.inner.value;
              uint128 fromIndex = q.items[0];
              bool fromNestedIndex = q.inner.flags[1];
              uint256 fromLength = q.items.length;
              return (fromLocal, fromPath, fromIndex, fromNestedIndex, fromLength);
          }
      }
    `,
    calls: [
      { functionName: "values", args: [QUERY, 5n] },
      { functionName: "values", args: [{ ...QUERY, items: [] }, 5n], reverts: true },
    ],
  },
  "a parameter, a local, a field path, an index and a length: the declared type: references": {
    ts: DECLARED,
    lens: "ReferencesLens",
    solidity: `${structs}
      contract ReferencesLens {
          function references(Query calldata q)
              external
              view
              returns (Inner memory, uint128[] memory, string memory, address, bool[] memory)
          {
              Inner memory inner = q.inner;
              uint128[] memory items = q.items;
              string memory name = q.name;
              Query memory whole = q;
              bool[] memory flags = inner.flags;
              return (inner, items, name, whole.owner, flags);
          }
      }
    `,
    calls: [{ functionName: "references", args: [QUERY] }],
  },
  "a call, a conversion, new Struct and array(T, n): the type declared or named: called": {
    ts: NAMED_TYPES,
    lens: "CalledLens",
    solidity: `
      contract CalledLens {
          function called(uint128 x) external view returns (uint128, uint64, address, int256, bytes32, bytes4) {
              uint128 fromHelper = half(x);
              uint64 narrowed = uint64(x);
              address nobody = address(0);
              int256 negative = int256(-1);
              bytes32 word = bytes32(uint256(x));
              bytes4 selector = bytes4(hex"01020304");
              return (fromHelper, narrowed, nobody, negative, word, selector);
          }

          function half(uint128 x) internal pure returns (uint128) {
              return x / 2;
          }
      }
    `,
    calls: [
      { functionName: "called", args: [9n] },
      { functionName: "called", args: [2n ** 128n - 1n] },
    ],
  },
  "a call, a conversion, new Struct and array(T, n): the type declared or named: built": {
    ts: NAMED_TYPES,
    lens: "BuiltLens",
    solidity: `
      struct Inner {
          uint64 value;
          bool[] flags;
      }

      contract BuiltLens {
          function built(uint64 value, uint256 n)
              external
              view
              returns (Inner memory, Inner memory, uint128[] memory, address[][] memory)
          {
              Inner memory zero;
              bool[] memory flags = new bool[](n);
              Inner memory filled = Inner({value: value, flags: flags});
              uint128[] memory amounts = new uint128[](n);
              address[][] memory table = new address[][](n);
              return (zero, filled, amounts, table);
          }
      }
    `,
    calls: [
      { functionName: "built", args: [3n, 2n] },
      { functionName: "built", args: [0n, 0n] },
    ],
  },
  "a literal or a module constant: uint256, bool, string, address": {
    ts: `${IMPORTS}${declarations}
      export const LiteralTypeLens = lens({
        literals(): [uint256, uint256, uint256, bool, bool, string, address] {
          const integer = 5n;
          const unsuffixed = 5;
          const scale = SCALE;
          const yes = true;
          const no = false;
          const text = "text";
          const owner = "${OWNER}";
          return [integer, unsuffixed, scale, yes, no, text, owner];
        },
      });
    `,
    solidity: `
      contract LiteralTypeLens {
          function literals() external view returns (uint256, uint256, uint256, bool, bool, string memory, address) {
              uint256 integer = 5;
              uint256 unsuffixed = 5;
              uint256 scale = 10 ** 6;
              bool yes = true;
              bool no = false;
              string memory text = "text";
              address owner = ${OWNER};
              return (integer, unsuffixed, scale, yes, no, text, owner);
          }
      }
    `,
    calls: [{ functionName: "literals" }],
  },
  "a module constant: the type its own initializer has, in its module or in another": {
    ts: {
      "lens.ts": `${IMPORTS}
      import { LABEL, LIMIT, OPEN } from "./constants.js";
      ${declarations}
      const ENABLED = true;
      const NAME = "name";
      const ALSO_ENABLED = ENABLED;
      const DOUBLE = SCALE * 2n;

      export const ConstantTypeLens = lens({
        constants(): [bool, string, bool, uint256, bool, string, uint256] {
          const enabled = ENABLED;
          const name = NAME;
          const also = ALSO_ENABLED;
          const double = DOUBLE;
          const open = OPEN;
          const label = LABEL;
          const limit = LIMIT;
          return [enabled, name, also, double, open, label, limit];
        },
      });
    `,
      "constants.ts": `
      export const OPEN = false;
      export const LABEL = "label";
      export const LIMIT = ~0n & 0xffn;
    `,
    },
    solidity: `
      contract ConstantTypeLens {
          function constants() external view returns (bool, string memory, bool, uint256, bool, string memory, uint256) {
              bool enabled = true;
              string memory name = "name";
              bool also = true;
              uint256 double = (10 ** 6) * 2;
              bool open = false;
              string memory label = "label";
              uint256 limit = ~0 & 0xff;
              return (enabled, name, also, double, open, label, limit);
          }
      }
    `,
    calls: [{ functionName: "constants" }],
  },
  "a comparison, &&, || and !: bool: ordered": {
    ts: BOOLS,
    lens: "OrderedLens",
    solidity: `
      contract OrderedLens {
          function ordered(uint256 x, uint256 y) external view returns (bool, bool, bool, bool) {
              bool less = x < y;
              bool atMost = x <= y;
              bool more = x > y;
              bool atLeast = x >= y;
              return (less, atMost, more, atLeast);
          }
      }
    `,
    calls: [
      { functionName: "ordered", args: [1n, 2n] },
      { functionName: "ordered", args: [2n, 2n] },
      { functionName: "ordered", args: [MAX_UINT256, 2n] },
    ],
  },
  "a comparison, &&, || and !: bool: equal": {
    ts: BOOLS,
    lens: "EqualLens",
    solidity: `
      contract EqualLens {
          function equal(uint256 x, uint256 y) external view returns (bool, bool, bool, bool) {
              bool same = x == y;
              bool strictlySame = x == y;
              bool different = x != y;
              bool strictlyDifferent = x != y;
              return (same, strictlySame, different, strictlyDifferent);
          }
      }
    `,
    calls: [
      { functionName: "equal", args: [1n, 2n] },
      { functionName: "equal", args: [2n, 2n] },
    ],
  },
  "a comparison, &&, || and !: bool: logical": {
    ts: BOOLS,
    lens: "LogicalLens",
    solidity: `
      contract LogicalLens {
          function logical(bool a, bool b) external view returns (bool, bool, bool) {
              bool both = a && b;
              bool either = a || b;
              bool neither = !either;
              return (both, either, neither);
          }
      }
    `,
    calls: [
      { functionName: "logical", args: [true, false] },
      { functionName: "logical", args: [true, true] },
      { functionName: "logical", args: [false, false] },
    ],
  },
  "a local keeps its type for the scope it is declared in: scoped": {
    ts: SCOPES,
    lens: "ScopedLens",
    solidity: `
      contract ScopedLens {
          function scoped(uint64 x, bool flag) external view returns (uint256, bool, uint64) {
              uint256 total = 1;
              bool seen = false;
              uint64 last = x;
              if (flag) {
                  uint64 inBlock = x;
                  uint64 copy = inBlock;
                  last = copy / 2;
              } else {
                  bool inBlock = x > 3;
                  bool copy = inBlock;
                  seen = copy;
              }
              {
                  uint256 inBlock = 10 ** 6;
                  uint256 copy = inBlock;
                  total += copy;
              }
              return (total, seen, last);
          }
      }
    `,
    calls: [
      { functionName: "scoped", args: [9n, true] },
      { functionName: "scoped", args: [9n, false] },
      { functionName: "scoped", args: [2n, false] },
    ],
  },
  "a local keeps its type for the scope it is declared in: counted": {
    ts: SCOPES,
    lens: "CountedLens",
    solidity: `
      contract CountedLens {
          function counted(uint64 x, uint64 y) external view returns (uint64, uint256) {
              (uint64 quotient, uint64 remainder) = divMod(x, y);
              uint64 q = quotient;
              uint256 steps = 0;
              for (uint64 i = remainder; i > 0; i--) {
                  uint64 step = i;
                  steps += step;
              }
              uint256 i = steps;
              return (q, i);
          }

          function divMod(uint64 x, uint64 y) internal pure returns (uint64, uint64) {
              return (x / y, x % y);
          }
      }
    `,
    calls: [
      { functionName: "counted", args: [17n, 5n] },
      { functionName: "counted", args: [17n, 0n], reverts: true },
    ],
  },
};
describePairs("the type of a local", pairs);

describe("a local with no initializer is written with its zero value", () => {
  const ts = `${IMPORTS}
    class Pair extends Struct({ low: uint128, high: uint128 }) {}

    export const ZeroLens = lens({
      zero(x: uint256): [uint256, bool, address, bytes32, string, Pair, array<uint256>] {
        let count = 0n;
        let found = false;
        let who = address(0n);
        let id = bytes32(0n);
        let text = "";
        const pair = new Pair();
        let values = array(uint256, 0n);
        if (x > 0n) {
          count = x;
          found = true;
          who = address(uint160(x));
          id = bytes32(x);
          text = "set";
          pair.high = uint128(x);
          values = array(uint256, x);
        }
        return [count, found, who, id, text, pair, values];
      },
    });
  `;
  const solidity = (locals: string) => `
    struct Pair {
        uint128 low;
        uint128 high;
    }

    contract ZeroLens {
        function zero(uint256 x)
            external
            view
            returns (uint256, bool, address, bytes32, string memory, Pair memory, uint256[] memory)
        {
            ${locals}
            if (x > 0) {
                count = x;
                found = true;
                who = address(uint160(x));
                id = bytes32(x);
                text = "set";
                pair.high = uint128(x);
                values = new uint256[](x);
            }
            return (count, found, who, id, text, pair, values);
        }
    }
  `;
  // What the lens prints as: each zero value spelled out. A struct is the exception, as in Solidity.
  const written = solidity(`
    uint256 count = 0;
    bool found = false;
    address who = address(0);
    bytes32 id = bytes32(0);
    string memory text = "";
    Pair memory pair;
    uint256[] memory values = new uint256[](0);
  `);
  // The same function with locals that have no initializer, which the syntax has no form for.
  const bare = solidity(`
    uint256 count;
    bool found;
    address who;
    bytes32 id;
    string memory text;
    Pair memory pair;
    uint256[] memory values;
  `);
  const evm = useEvm();

  it("the printed Solidity spells each zero value", async () => {
    expectSameAst(await compilePair({ ts, solidity: written }));
  });

  it.skipIf(!requireAnvil())("and it gives the bytes the locals without initializers give", async () => {
    const outcomes = await expectSameExecution(evm(), await compilePair({ ts, solidity: bare }), [
      { functionName: "zero", args: [0n] },
      { functionName: "zero", args: [3n] },
      { functionName: "zero", args: [2n ** 128n] },
    ]);
    // The last asks for more memory than a call can pay for, on both sides.
    expect(outcomes.map((outcome) => outcome.status)).toEqual(["success", "success", "revert"]);
  });
});

describe("the type of a local: rejections", () => {
  const lens = (body: string, head = "") => `${IMPORTS}
class Pair extends Struct({ low: uint128, high: uint128 }) {}
const half = internal(pure(uint256).returns(uint256), (x) => x / 2n);
${head}
export const Lens = lens({
  f(x: uint256, p: Pair): uint256 {
    ${body}
  },
});
`;
  const NAME_THE_TYPE =
    "this local's type cannot be copied from its initializer: name the type with a conversion, for example uint256(…)";

  for (const [what, initializer] of [
    ["arithmetic", "x * 2n"],
    ["a conditional", "x > 1n ? x : 1n"],
    ["a negation", "-x"],
    ["a complement", "~x"],
    ["an increment", "x++"],
    ["an assignment", "(x += 1n)"],
    ["a shift", "x << 1n"],
    ["a field the struct does not declare", "p.middle"],
    ["a field of a value that is not a struct", "x.low"],
    ["a helper that is not called", "half"],
    ["a type that is not called", "uint256"],
    ["a call that declares no type", "require(x > 0n)"],
  ] as const)
    it(`${what} has no type to copy`, async () => {
      const code = lens(`const y = ${initializer};\n    return uint256(y);`);
      // The error is at the initializer, inside the parentheses where it has them.
      const { line, column } = positionIn(code, `= ${initializer};`);
      await expectRejection(code, {
        message: NAME_THE_TYPE,
        line,
        column: column + (initializer.startsWith("(") ? 3 : 2),
      });
    });

  describe("an annotation that names another Solidity type than the initializer has", () => {
    const refused = (named: string, copied: string) =>
      `this annotation names ${named}, and a local takes the type of its initializer, which is ${copied}: an annotation converts nothing. `;
    const convert = (name: string, named: string) => `Convert the value instead, as in const ${name} = ${named}(…)`;

    for (const [what, body, at, message] of [
      [
        "a wider integer, on a const",
        "const wide: uint256 = p.low;\n    return wide + 1n;",
        "uint256 = p.low",
        refused("uint256", "uint128") + convert("wide", "uint256"),
      ],
      [
        "a narrower integer, on a let",
        "let narrow: uint8 = x;\n    return narrow;",
        "uint8 = x",
        refused("uint8", "uint256") + convert("narrow", "uint8"),
      ],
      [
        "bytes32 for an address",
        "const who: bytes32 = address(uint160(x));\n    return x;",
        "bytes32 = address",
        refused("bytes32", "address") + convert("who", "bytes32"),
      ],
      [
        "an integer for a struct",
        "const low: uint128 = p;\n    return x;",
        "uint128 = p",
        refused("uint128", "Pair") + convert("low", "uint128"),
      ],
    ] as const)
      it(`${what}, is refused at the annotation`, async () => {
        const code = lens(body);
        await expectRejection(code, { message, ...positionIn(code, at) });
      });

    it("is refused where the package's type is imported under another name, or only as a type", async () => {
      const code = lens(
        "const wide: Wide = p.low;\n    return wide;",
        'import { uint256 as Wide } from "@morpho-org/viem-dlc/solidity";',
      );
      await expectRejection(code, {
        message: refused("uint256", "uint128") + convert("wide", "uint256"),
        ...positionIn(code, "Wide = p.low"),
      });
      const typeOnly = lens(
        "const wide: Word = p.low;\n    return wide;",
        'import type { uint256 as Word } from "@morpho-org/viem-dlc/solidity";',
      );
      await expectRejection(typeOnly, {
        message: refused("uint256", "uint128") + convert("wide", "uint256"),
        ...positionIn(typeOnly, "Word = p.low"),
      });
    });
  });

  describe("an annotation that is not provably the type of the initializer", () => {
    const unproven = (copied?: string) =>
      `this annotation is not, by the package's own type or by a struct this module declares, the type of its initializer${
        copied === undefined ? "" : `, which is ${copied}`
      }: a local takes that type, and an annotation converts nothing. Remove the annotation, or convert the value to name another type, for example uint256(…)`;

    for (const [what, body, at, copied, head] of [
      ["bigint", "const wide: bigint = p.low;\n    return wide + 1n;", "bigint = p.low", "uint128", ""],
      ["number", "let count: number = 1;\n    return x;", "number = 1", "uint256", ""],
      [
        "a type alias",
        "const wide: Wide = p.low;\n    return wide;",
        "Wide = p.low",
        "uint128",
        "type Wide = uint256;",
      ],
      [
        "a type alias declared in the body under the package's name",
        "type uint128 = bigint;\n    const low: uint128 = p.low;\n    return x;",
        "uint128 = p.low",
        "uint128",
        "",
      ],
      [
        "a qualified name",
        "const wide: sol.uint256 = x;\n    return wide;",
        "sol.uint256 = x",
        "uint256",
        'import type * as sol from "@morpho-org/viem-dlc/solidity";',
      ],
      ["a global type", "const wide: Number = x;\n    return x;", "Number = x", "uint256", ""],
      [
        "a type with arguments",
        "const listed: Array<bigint> = array(uint256, 1n);\n    return x;",
        "Array<bigint>",
        "uint256[]",
        "",
      ],
      [
        "an array type",
        "const listed: uint256[] = array(uint256, 1n);\n    return x;",
        "uint256[] = array",
        "uint256[]",
        "",
      ],
      [
        "a name of the package that is no type",
        "const made: Struct = new Pair();\n    return x;",
        "Struct = new",
        "Pair",
        "",
      ],
      ["a struct for an integer", "const pair: Pair = half(x);\n    return x;", "Pair = half", "uint256", ""],
      [
        "on a destructuring pattern",
        "const [low, high]: [bigint, bigint] = split(x);\n    return low + high;",
        "[bigint, bigint]",
        undefined,
        "const split = internal(pure(uint256).returns(uint256, uint256), (v) => [v, v]);",
      ],
      [
        "on a local an assembly block initializes",
        'const word: bigint = assembly("memory-safe", () => {\n      return x;\n    });\n    return word;',
        "bigint = assembly",
        "uint256",
        'import { assembly } from "@morpho-org/viem-dlc/solidity";',
      ],
    ] as const)
      it(`${what}, is refused at the annotation`, async () => {
        const code = lens(body, head);
        await expectRejection(code, { message: unproven(copied), ...positionIn(code, at) });
      });

    it("a struct imported from another module, which is not followed, is refused at the annotation", async () => {
      const code = lens(
        "const other: Other = new Other();\n    return other.value;",
        'import { Other } from "./types.js";',
      );
      await expectRejection(
        {
          "lens.ts": code,
          "types.ts": `import { Struct, uint256 } from "@morpho-org/viem-dlc/solidity";\nexport class Other extends Struct({ value: uint256 }) {}\n`,
        },
        { message: unproven("Other"), ...positionIn(code, "Other = new") },
      );
    });
  });

  it("an annotation that names the type of the initializer is accepted, and changes nothing", async () => {
    const code = lens(
      `const low: uint128 = p.low;
    let total: uint256 = x;
    const pair: Pair = p;
    const who: address = address(uint160(x));
    const high: Narrow = p.high;
    const word: Word = assembly("memory-safe", () => {
      return x;
    });
    total += low + high + pair.low + word;
    return who == address(0) ? total : x;`,
      `import { assembly, uint128 as Narrow } from "@morpho-org/viem-dlc/solidity";
import type { uint256 as Word } from "@morpho-org/viem-dlc/solidity";`,
    );
    const printed = (await buildSnippet(code)).lenses[0]?.printed.solidity ?? "";
    for (const line of [
      "uint128 low = p.low;",
      "uint256 total = x;",
      "Pair memory pair = p;",
      "address who = address(uint160(x));",
      "uint128 high = p.high;",
      "uint256 word;",
    ])
      expect(printed).toContain(line);
  });

  it("a local needs an initializer", async () => {
    const code = lens("let y;\n    y = x;\n    return y;");
    await expectRejection(code, {
      message: "a local needs an initializer; a local with none is written with its zero value",
      ...positionIn(code, "y;"),
    });
  });

  it("a local is declared with const or let", async () => {
    const code = lens("var y = x;\n    return y;");
    await expectRejection(code, { message: "a local is declared with const or let", ...positionIn(code, "var y") });
  });

  it("a local is used after it is declared", async () => {
    const code = lens("y = x;\n    let y = 0n;\n    return y;");
    await expectRejection(code, { message: '"y" is used before it is declared', ...positionIn(code, "y = x") });
  });

  it("a helper is not a value", async () => {
    const code = lens("return half;");
    await expectRejection(code, {
      message: '"half" is a helper and cannot be used as a value here',
      ...positionIn(code, "half;"),
    });
  });

  it("a struct is not a value", async () => {
    const code = lens("return x + Pair;");
    await expectRejection(code, {
      message: '"Pair" is a struct and cannot be used as a value here',
      ...positionIn(code, "Pair;"),
    });
  });

  it("a module constant that is arithmetic over what is not an integer has no type to copy", async () => {
    const code = lens("const both = BOTH;\n    return x;", 'const BOTH = "a" + "b";');
    await expectRejection(code, { message: NAME_THE_TYPE, ...positionIn(code, "BOTH;") });
  });

  it("solc checks a module constant that does not fit the type it has, where it is used", async () => {
    const code = lens("const below = BELOW;\n    return below;", "const BELOW = -1n;");
    await expectRejection(code, {
      message: "Type int_const -1 is not implicitly convertible to expected type uint256.",
      ...positionIn(code, "const below"),
      source: "solc",
    });
  });

  it("solc checks what a conversion that names a type is given, at the TypeScript position", async () => {
    const code = lens("const flag = bool(x * 2n);\n    return flag ? x : 0n;");
    await expectRejection(code, {
      message: 'Explicit type conversion not allowed from "uint256" to "bool".',
      ...positionIn(code, "bool(x * 2n)"),
      source: "solc",
    });
  });
});
