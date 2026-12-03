/**
 * Loops: `while`, `do…while`, `for`, `break` and `continue`, each printed as the same Solidity statement.
 */
import { describe, it } from "vitest";

import { describePairs, type ExecutedPair, IMPORTS, MAX_UINT256 } from "./helpers/core.js";
import { expectRejection, positionIn } from "./helpers/harness.js";

const WHILE = `${IMPORTS}
      export const StepsLens = lens({
        steps(x: uint256, limit: uint256): uint256 {
          let count = 0n;
          while (x != 1n) {
            if (count == limit) break;
            count++;
            if (x % 2n == 0n) {
              x /= 2n;
              continue;
            }
            x = 3n * x + 1n;
          }
          return count;
        },
      });

      // A loop whose body is one statement, not a block.
      export const Log2Lens = lens({
        log2(x: uint256): uint256 {
          let n = 0n;
          while ((x >>= 1n) > 0n) n++;
          return n;
        },
      });
`;

const DO_WHILE = `${IMPORTS}
      export const DigitsLens = lens({
        digits(x: uint256): uint256 {
          let n = 0n;
          do {
            n++;
            x /= 10n;
          } while (x != 0n);
          return n;
        },
      });

      // The body runs once before the test, and here it is one statement.
      export const FirstMultipleLens = lens({
        firstMultiple(step: uint256, floor: uint256): uint256 {
          let x = 0n;
          do x += step;
          while (x < floor);
          return x;
        },
      });

      export const SkipEvenLens = lens({
        skipEven(n: uint256): uint256 {
          let sum = 0n;
          let i = 0n;
          do {
            i++;
            if (i % 2n == 0n) continue;
            if (i > 9n) break;
            sum += i;
          } while (i < n);
          return sum;
        },
      });
`;

const FOR = `${IMPORTS}
      const bump = internal(pure(uint256).returns(uint256), (i) => i + 1n);

      export const TriangleLens = lens({
        triangle(n: uint256): uint256 {
          let sum = 0n;
          for (let i = 1n; i <= n; i++) {
            sum += i;
          }
          return sum;
        },
      });

      // One statement as the body, and a counter written without the n suffix.
      export const FactorialLens = lens({
        factorial(n: uint256): uint256 {
          let product = uint256(1n);
          for (let i = 2; i <= n; i++) product *= i;
          return product;
        },
      });

      // The init assigns a local declared before the loop, and the update is a compound assignment.
      export const EvensLens = lens({
        evens(n: uint256): uint256 {
          let sum = 0n;
          let i = 0n;
          for (i = 2n; i <= n; i += 2n) sum += i;
          return sum + i;
        },
      });

      // No init, and a prefix update.
      export const CountdownLens = lens({
        countdown(n: uint256): uint256 {
          let visited = 0n;
          for (; n > 0n; --n) visited++;
          return visited;
        },
      });

      // No test: the loop ends on a break. The update calls a helper.
      export const FirstSquareAboveLens = lens({
        firstSquareAbove(floor: uint256): uint256 {
          let found = 0n;
          for (let i = 0n; ; i = bump(i)) {
            if (i * i <= floor) continue;
            found = i * i;
            break;
          }
          return found;
        },
      });

      // A loop in a loop, each with its own counter of the same name in its own scope.
      export const GridLens = lens({
        grid(rows: uint256, columns: uint256): uint256 {
          let cells = 0n;
          for (let i = 0n; i < rows; i++) {
            for (let j = 0n; j < columns; j++) cells += i * columns + j;
          }
          for (let i = 0n; i < columns; i++) cells++;
          return cells;
        },
      });

      // No part at all.
      export const ForeverLens = lens({
        forever(limit: uint256): uint256 {
          let i = 0n;
          for (;;) {
            if (i == limit) return i;
            i++;
          }
        },
      });
`;

const pairs: Record<string, ExecutedPair> = {
  "while, break and continue: steps": {
    ts: WHILE,
    lens: "StepsLens",
    solidity: `
      contract StepsLens {
          function steps(uint256 x, uint256 limit) external view returns (uint256) {
              uint256 count = 0;
              while (x != 1) {
                  if (count == limit) break;
                  count++;
                  if (x % 2 == 0) {
                      x /= 2;
                      continue;
                  }
                  x = 3 * x + 1;
              }
              return count;
          }
      }
    `,
    calls: [
      { functionName: "steps", args: [6n, 100n] },
      { functionName: "steps", args: [6n, 3n] },
      { functionName: "steps", args: [1n, 0n] },
      { functionName: "steps", args: [0n, 5n] },
      // An odd number so large that 3x + 1 overflows.
      { functionName: "steps", args: [MAX_UINT256, 10n], reverts: true },
    ],
  },
  "while, break and continue: log2": {
    ts: WHILE,
    lens: "Log2Lens",
    solidity: `
      contract Log2Lens {
          function log2(uint256 x) external view returns (uint256) {
              uint256 n = 0;
              while ((x >>= 1) > 0) n++;
              return n;
          }
      }
    `,
    calls: [
      { functionName: "log2", args: [0n] },
      { functionName: "log2", args: [1n] },
      { functionName: "log2", args: [1024n] },
      { functionName: "log2", args: [MAX_UINT256] },
    ],
  },
  "do…while: digits": {
    ts: DO_WHILE,
    lens: "DigitsLens",
    solidity: `
      contract DigitsLens {
          function digits(uint256 x) external view returns (uint256) {
              uint256 n = 0;
              do {
                  n++;
                  x /= 10;
              } while (x != 0);
              return n;
          }
      }
    `,
    calls: [
      { functionName: "digits", args: [0n] },
      { functionName: "digits", args: [9n] },
      { functionName: "digits", args: [12345n] },
    ],
  },
  "do…while: firstMultiple": {
    ts: DO_WHILE,
    lens: "FirstMultipleLens",
    solidity: `
      contract FirstMultipleLens {
          function firstMultiple(uint256 step, uint256 floor) external view returns (uint256) {
              uint256 x = 0;
              do x += step; while (x < floor);
              return x;
          }
      }
    `,
    calls: [
      { functionName: "firstMultiple", args: [7n, 0n] },
      { functionName: "firstMultiple", args: [7n, 30n] },
      { functionName: "firstMultiple", args: [MAX_UINT256, MAX_UINT256] },
      { functionName: "firstMultiple", args: [MAX_UINT256 - 1n, MAX_UINT256], reverts: true },
    ],
  },
  "do…while: skipEven": {
    ts: DO_WHILE,
    lens: "SkipEvenLens",
    solidity: `
      contract SkipEvenLens {
          function skipEven(uint256 n) external view returns (uint256) {
              uint256 sum = 0;
              uint256 i = 0;
              do {
                  i++;
                  if (i % 2 == 0) continue;
                  if (i > 9) break;
                  sum += i;
              } while (i < n);
              return sum;
          }
      }
    `,
    calls: [
      { functionName: "skipEven", args: [0n] },
      { functionName: "skipEven", args: [6n] },
      { functionName: "skipEven", args: [100n] },
    ],
  },
  "for, with each part present and absent: triangle": {
    ts: FOR,
    lens: "TriangleLens",
    solidity: `
      contract TriangleLens {
          function triangle(uint256 n) external view returns (uint256) {
              uint256 sum = 0;
              for (uint256 i = 1; i <= n; i++) {
                  sum += i;
              }
              return sum;
          }
      }
    `,
    calls: [
      { functionName: "triangle", args: [0n] },
      { functionName: "triangle", args: [100n] },
    ],
  },
  "for, with each part present and absent: factorial": {
    ts: FOR,
    lens: "FactorialLens",
    solidity: `
      contract FactorialLens {
          function factorial(uint256 n) external view returns (uint256) {
              uint256 product = uint256(1);
              for (uint256 i = 2; i <= n; i++) product *= i;
              return product;
          }
      }
    `,
    calls: [
      { functionName: "factorial", args: [0n] },
      { functionName: "factorial", args: [20n] },
      // 58! is past 2^256.
      { functionName: "factorial", args: [58n], reverts: true },
    ],
  },
  "for, with each part present and absent: evens": {
    ts: FOR,
    lens: "EvensLens",
    solidity: `
      contract EvensLens {
          function evens(uint256 n) external view returns (uint256) {
              uint256 sum = 0;
              uint256 i = 0;
              for (i = 2; i <= n; i += 2) sum += i;
              return sum + i;
          }
      }
    `,
    calls: [
      { functionName: "evens", args: [1n] },
      { functionName: "evens", args: [11n] },
    ],
  },
  "for, with each part present and absent: countdown": {
    ts: FOR,
    lens: "CountdownLens",
    solidity: `
      contract CountdownLens {
          function countdown(uint256 n) external view returns (uint256) {
              uint256 visited = 0;
              for (; n > 0; --n) visited++;
              return visited;
          }
      }
    `,
    calls: [
      { functionName: "countdown", args: [0n] },
      { functionName: "countdown", args: [17n] },
    ],
  },
  "for, with each part present and absent: firstSquareAbove": {
    ts: FOR,
    lens: "FirstSquareAboveLens",
    solidity: `
      contract FirstSquareAboveLens {
          function firstSquareAbove(uint256 floor) external view returns (uint256) {
              uint256 found = 0;
              for (uint256 i = 0; ; i = bump(i)) {
                  if (i * i <= floor) continue;
                  found = i * i;
                  break;
              }
              return found;
          }

          function bump(uint256 i) internal pure returns (uint256) {
              return i + 1;
          }
      }
    `,
    calls: [
      { functionName: "firstSquareAbove", args: [0n] },
      { functionName: "firstSquareAbove", args: [99n] },
    ],
  },
  "for, with each part present and absent: grid": {
    ts: FOR,
    lens: "GridLens",
    solidity: `
      contract GridLens {
          function grid(uint256 rows, uint256 columns) external view returns (uint256) {
              uint256 cells = 0;
              for (uint256 i = 0; i < rows; i++) {
                  for (uint256 j = 0; j < columns; j++) cells += i * columns + j;
              }
              for (uint256 i = 0; i < columns; i++) cells++;
              return cells;
          }
      }
    `,
    calls: [
      { functionName: "grid", args: [0n, 4n] },
      { functionName: "grid", args: [3n, 4n] },
    ],
  },
  "for, with each part present and absent: forever": {
    ts: FOR,
    lens: "ForeverLens",
    solidity: `
      contract ForeverLens {
          function forever(uint256 limit) external view returns (uint256) {
              uint256 i = 0;
              for (;;) {
                  if (i == limit) return i;
                  i++;
              }
          }
      }
    `,
    calls: [
      { functionName: "forever", args: [0n] },
      { functionName: "forever", args: [12n] },
    ],
  },
};

describePairs("loops", pairs);

describe("loops: rejections", () => {
  const lens = (body: string) => `${IMPORTS}
export const Lens = lens({
  f(x: uint256): uint256 {
    ${body}
  },
});
`;

  it("a for loop declares one local", async () => {
    const code = lens("for (let i = 0n, j = 0n; i < x; i++) j++;\n    return x;");
    await expectRejection(code, { message: "a for loop declares one local", ...positionIn(code, "let i = 0n, j") });
  });

  it("the init of a for loop is a declaration or a statement", async () => {
    const code = lens("for (x; x < 3n; x++) {}\n    return x;");
    await expectRejection(code, { message: "this expression is not a statement", ...positionIn(code, "x; x < 3n") });
  });

  it("the update of a for loop is one statement, not several joined by a comma", async () => {
    const code = lens("let j = 0n;\n    for (let i = 0n; i < x; i++, j++) {}\n    return j;");
    await expectRejection(code, { message: "this expression is not a statement", ...positionIn(code, "i++, j++") });
  });

  it("a local of a for loop is declared with const or let", async () => {
    const code = lens("for (var i = 0n; i < x; i++) {}\n    return x;");
    await expectRejection(code, { message: "a local is declared with const or let", ...positionIn(code, "var i") });
  });

  it("for…in has no Solidity form", async () => {
    const code = lens("for (const i in [x]) return x;\n    return x;");
    await expectRejection(code, {
      message: "cannot contain this statement (ForInStatement)",
      ...positionIn(code, "for ("),
    });
  });

  it("a label has no Solidity form", async () => {
    const code = lens("outer: while (x > 0n) {\n      break outer;\n    }\n    return x;");
    await expectRejection(code, {
      message: "cannot contain this statement (LabeledStatement)",
      ...positionIn(code, "outer:"),
    });
  });

  it("the empty statement is not the body of a loop", async () => {
    const code = lens("while (x++ < 3n);\n    return x;");
    await expectRejection(code, { message: "an empty one is written {}", ...positionIn(code, ";\n    return") });
  });

  it("the empty statement is not the body of an if", async () => {
    const code = lens("if (x > 3n);\n    else x = 3n;\n    return x;");
    await expectRejection(code, { message: "an empty one is written {}", ...positionIn(code, ";\n    else") });
  });
});
