/**
 * Scopes: a name means its nearest binding. The transform reads module-level bindings, so a nearer one,
 * a parameter or a local of the code around a lens, is never taken for the module-level name it shares.
 */
import path from "node:path";

import { describe, expect, it } from "vitest";

import { build, find, parseModule } from "../../src/solidity/build/index.js";

import { describePairs } from "./helpers/core.js";
import { expectRejection, positionIn } from "./helpers/harness.js";

const PACKAGE = "@morpho-org/viem-dlc/solidity";
const FILE = path.join(import.meta.dirname, "__fixtures__", "lens.ts");

/** The lenses the transform finds in a module that imports nothing but the package. */
const lensesOf = async (code: string) =>
  (await build(code, FILE, { resolve: () => undefined, addDependency: () => {} }, { cache: false }))?.lenses.map(
    (lens) => lens.resolved.name,
  ) ?? null;

/** [what is refused, the module, where the error points, the message] */
type Case = readonly [name: string, code: string, at: string, message: string];

const refuses = (cases: readonly Case[]) => {
  for (const [name, code, at, message] of cases)
    it(`refuses ${name}`, async () => {
      await expectRejection(code, { message, ...positionIn(code, at), source: "transform" });
    });
};

describe("a name that a nearer binding hides is not the package's lens", () => {
  it("leaves a function whose parameter is named lens as it is", async () => {
    const code = `import { lens } from "${PACKAGE}";
export function wrap(lens) {
  const NotALens = lens({});
  return NotALens;
}
`;
    expect(find(parseModule(FILE, code))).toEqual([]);
    expect(await lensesOf(code)).toBeNull();
  });

  it("leaves a local, a caught value and a namespace parameter of the same name as they are", async () => {
    const code = `import * as sol from "${PACKAGE}";
import { lens, uint256 } from "${PACKAGE}";
export function local(make) {
  const lens = make;
  const A = lens({});
  return A;
}
export function hoisted() {
  if (true) {
    var lens = () => 1;
  }
  const B = lens({});
  return B;
}
export function caught() {
  try {
    throw undefined;
  } catch (lens) {
    const C = lens({});
    return C;
  }
}
export const viaNamespace = (sol) => {
  const D = sol.lens({});
  return D;
};
export const Real = lens({ f(): uint256 { return 1n; } });
`;
    expect(await lensesOf(code)).toEqual(["Real"]);
  });

  it("leaves a name that a loop, a switch, a class, a function of a block or a namespace binds as it is", async () => {
    const code = `import { lens, uint256 } from "${PACKAGE}";
export function counted(make) {
  for (let lens = make; ; ) {
    const A = lens({});
    return A;
  }
}
export function listed(makers) {
  for (const lens of makers) {
    const B = lens({});
    return B;
  }
}
export function keyed(makers) {
  for (const lens in makers) {
    const C = lens({});
    return C;
  }
}
export function switched(make, on) {
  switch (on) {
    case 0:
      const lens = make;
    default:
      const D = lens({});
      return D;
  }
}
export function declared() {
  for (;;) {
    function lens(methods) {
      return methods;
    }
    const E = lens({});
    return E;
  }
}
export function classed() {
  class lens {
    static again() {
      const F = lens({});
      return F;
    }
  }
  return lens;
}
export const expressed = class lens {
  static again() {
    const G = lens({});
    return G;
  }
};
export namespace inner {
  export const lens = (methods: object) => methods;
  export const H = lens({});
}
export const Real = lens({ f(): uint256 { return 1n; } });
`;
    expect(await lensesOf(code)).toEqual(["Real"]);
  });
});

describe("a lens cannot capture a binding of the code around it", () => {
  const CAPTURE = (name: string) =>
    `"${name}" is a parameter or a local of the code around this lens, which a lens cannot capture`;
  refuses([
    [
      "a parameter of the enclosing function, where a module constant has the same name",
      `import { lens, uint256 } from "${PACKAGE}";
const limit = 3n;
export function make(limit = 9n) {
  const Lens = lens({
    run(): uint256 { return limit; },
  });
  return Lens;
}
`,
      "limit; }",
      CAPTURE("limit"),
    ],
    [
      "a parameter of the enclosing function, where no module-level name is the same",
      `import { lens, uint256 } from "${PACKAGE}";
export function make(limit = 9n) {
  const Lens = lens({
    run(): uint256 { return limit; },
  });
  return Lens;
}
`,
      "limit; }",
      CAPTURE("limit"),
    ],
    [
      "a local of an enclosing block, named in a body",
      `import { lens, uint8, uint256 } from "${PACKAGE}";
export function make(wide) {
  {
    const uint256 = wide;
    const Lens = lens({ run(x: uint8): uint256 { return uint256(x); } });
    return Lens;
  }
}
`,
      "uint256(x)",
      CAPTURE("uint256"),
    ],
    [
      "a parameter of the enclosing function, listed as an immutable",
      `import { immutable, lens, uint256 } from "${PACKAGE}";
const total = immutable(uint256);
export const make = (total) => {
  const Lens = lens({ total }, { run(): uint256 { return 1n; } });
  return Lens;
};
`,
      "total }, {",
      CAPTURE("total"),
    ],
  ]);
});

describePairs("a parameter and a local hide a module-level name inside a lens, as in Solidity", {
  "a parameter and a block's local named like a module constant": {
    ts: `
      import { lens, uint256 } from "${PACKAGE}";
      const RATE = 17n;
      export const Lens = lens({
        run(RATE: uint256): uint256 {
          let n = RATE;
          {
            const RATE = 8n;
            n += RATE;
          }
          return n + RATE;
        },
      });
    `,
    solidity: `
      contract Lens {
          function run(uint256 RATE) external view returns (uint256) {
              uint256 n = RATE;
              {
                  uint256 RATE = 8;
                  n += RATE;
              }
              return n + RATE;
          }
      }
    `,
    calls: [{ functionName: "run", args: [5n] }],
  },
  "a lens made inside a function, from module-level names": {
    ts: `
      import { lens, uint256 } from "${PACKAGE}";
      const LIMIT = 3n;
      export function make(limit = 9n) {
        const Lens = lens({
          run(limit: uint256): uint256 { return limit + LIMIT; },
        });
        return Lens;
      }
    `,
    solidity: `
      contract Lens {
          function run(uint256 limit) external view returns (uint256) {
              return limit + 3;
          }
      }
    `,
    calls: [{ functionName: "run", args: [5n] }],
  },
});

describe("a local is not read before it is declared", () => {
  const lens = (body: string) => `import { assembly, lens, uint256 } from "${PACKAGE}";
import { add } from "${PACKAGE}/yul";
export const Lens = lens({
  read(x: uint256): uint256 {
    ${body}
  },
});
`;
  const EARLY = (name: string) => `"${name}" is used before it is declared`;
  refuses([
    [
      "a local of a block read above its declaration, where an outer local has the same name",
      lens(
        "let count = 7n;\n    {\n      const seen = count;\n      let count = 9n;\n      return seen + count;\n    }",
      ),
      "count;\n      let count",
      EARLY("count"),
    ],
    [
      "a local read in its own initializer, where an outer local has the same name",
      lens("let count = 7n;\n    {\n      const count = uint256(count + x);\n      return count;\n    }"),
      "count + x",
      EARLY("count"),
    ],
    [
      "a local of a for loop read in its own initializer, where a parameter has the same name",
      lens("let sum = 0n;\n    for (let x = uint256(x + 1n); x < 9n; x++) sum += x;\n    return sum;"),
      "x + 1n",
      EARLY("x"),
    ],
    [
      "a local read by an assembly block above its declaration, where an outer local has the same name",
      lens(
        'let a = 21n;\n    {\n      const value = assembly("memory-safe", () => a);\n      const a = x;\n      return value + a;\n    }',
      ),
      "a);",
      EARLY("a"),
    ],
    [
      "the local an assembly block is the initializer of, read by the block",
      lens('const value = assembly("memory-safe", () => add(value, x));\n    return value;'),
      "value, x",
      EARLY("value"),
    ],
  ]);
});

describePairs("an outer local is read where no nearer one is declared", {
  "a block that reads the function's local, and an assembly block that reads and declares its own": {
    ts: `
      import { assembly, lens, uint256 } from "${PACKAGE}";
      import { add } from "${PACKAGE}/yul";
      export const Lens = lens({
        read(x: uint256): uint256 {
          const count = 7n;
          {
            const seen = count;
            const value = assembly("memory-safe", () => {
              const a = add(seen, x);
              return a;
            });
            const a = value;
            return a;
          }
        },
      });
    `,
    solidity: `
      contract Lens {
          function read(uint256 x) external view returns (uint256) {
              uint256 count = 7;
              {
                  uint256 seen = count;
                  uint256 value;
                  assembly ("memory-safe") {
                      let a := add(seen, x)
                      value := a
                  }
                  uint256 a = value;
                  return a;
              }
          }
      }
    `,
    calls: [{ functionName: "read", args: [5n] }],
  },
});

describe("a binding of the same name that is not in scope where a lens is written does not hide it", () => {
  const LENS = "(() => {\n    const Lens = lens({ run(): uint256 { return 3n; } });\n    return Lens;\n  })()";
  it.each([
    [
      "the default of a parameter, beside a var of the function's body",
      `export function make(made = ${LENS}) {
  var lens = 1;
  return [made, lens];
}
`,
    ],
    [
      "the body of a function, beside a var of a static block of a class",
      `export function make() {
  class Inner {
    static {
      var lens = 1;
    }
  }
  const Lens = lens({ run(): uint256 { return 3n; } });
  return [Inner, Lens];
}
`,
    ],
    [
      "the discriminant of a switch, beside a const of one of its cases",
      `export function make() {
  switch (${LENS}.name) {
    case "":
      return 0;
    default:
      const lens = 1;
      return lens;
  }
}
`,
    ],
  ])("finds a lens written in %s", async (_where, rest) => {
    const code = `import { lens, uint256 } from "${PACKAGE}";\n${rest}`;
    expect(find(parseModule(FILE, code)).map((site) => site.name)).toEqual(["Lens"]);
    expect(await lensesOf(code)).toEqual(["Lens"]);
  });
});

describe("a module-level binding the transform does not read is not taken for a global", () => {
  const UNREAD = (name: string) => `"${name}" is a module-level binding a lens cannot read`;
  const lens = (declaration: string, body: string) => `import { lens, uint256 } from "${PACKAGE}";
${declaration}
export const Lens = lens({
  run(x: uint256): uint256 {
    return ${body};
  },
});
`;
  /** The same declaration and body in a helper of a JavaScript module, which keeps no annotation a lens method needs. */
  const helper = (declaration: string, body: string) => `import { internal, pure, uint256 } from "${PACKAGE}";
${declaration}
export const run = internal(pure(uint256).returns(uint256), (x) => ${body});
`;
  const written = [
    [
      "a conversion named by destructuring",
      "const { Number } = { Number: (x) => x + 8n };",
      "Number(x)",
      "Number(x)",
      UNREAD("Number"),
    ],
    [
      "a conversion named by a var inside a block",
      "if (true) {\n  var Number = (x) => x + 8n;\n}",
      "Number(x)",
      "Number(x)",
      UNREAD("Number"),
    ],
    ["a name declared by destructuring an array", "const [LIMIT] = [8n];", "x + LIMIT", "LIMIT;", UNREAD("LIMIT")],
    ["a name declared twice", "var LIMIT = 8n;\nvar LIMIT = 9n;", "x + LIMIT", "LIMIT;", UNREAD("LIMIT")],
    ["an enum", "enum Side {\n  Left,\n}", "x + Side.Left", "Side.Left", UNREAD("Side")],
  ] as const;
  refuses(written.map(([name, declaration, body, at, message]) => [name, lens(declaration, body), at, message]));

  it.each(
    written.slice(0, 2).map(([name, declaration, body, at, message]) => [name, helper(declaration, body), at, message]),
  )("refuses %s in the JavaScript a compiler makes of the module", async (_name, code, at, message) => {
    const caller = `import { lens, uint256 } from "${PACKAGE}";
import { run } from "./helper.js";
export const Lens = lens({ f(x: uint256): uint256 { return run(x); } });
`;
    await expectRejection(
      { "lens.ts": caller, "helper.js": code },
      { message, file: "helper.js", ...positionIn(code, at), source: "transform" },
    );
  });
});
