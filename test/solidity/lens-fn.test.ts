/**
 * A lens written as one method: const name = lens({ method(x: uint128): uint256 { … } }).
 *
 * The const names the contract, and the method's name, parameters and return type are the entry point's,
 * read from the method as it is written. What it prints is proven against Solidity written by hand: the
 * same AST, the same ABI, the same bytes returned and the same bytes reverted with.
 */
import path from "node:path";

import { lens, type uint8, uint256 } from "@morpho-org/viem-dlc/solidity";
import { type AbiFunction, encodeFunctionData } from "viem";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { build, type LensDiagnostic, transformSync } from "../../src/solidity/build/index.js";

import { type Evm, requireAnvil, startAnvil } from "./helpers/anvil.js";
import { emitJavaScript } from "./helpers/emit.js";
import {
  buildSnippet,
  compilePair,
  expectRejection,
  expectSameAst,
  positionIn,
  type Snippet,
} from "./helpers/harness.js";

const PACKAGE = "@morpho-org/viem-dlc/solidity";
const FILE = path.join(import.meta.dirname, "__fixtures__", "lens.ts");
const HOST = { resolve: () => undefined, addDependency: () => {} };

// These two are compiled where this file is loaded, by the plugin of vitest.config.ts: by the time the
// tests run, each call below is its compiled lens.
const stepped = lens({
  next(x: uint8): uint8 {
    return x + 1n;
  },
});
const widened = lens({
  widen(x: uint8): uint256 {
    const wide = uint256(x);
    return wide + 1n;
  },
});

/** One Anvil for the whole file. Absent where Anvil is not installed and the run is not CI. */
let node: Evm | undefined;
beforeAll(async () => {
  if (requireAnvil()) node = await startAnvil();
});
afterAll(() => node?.stop());
const evm = (): Evm => {
  if (!node) throw new Error("anvil is not running");
  return node;
};

const functionsOf = (abi: readonly unknown[]) =>
  (abi as readonly AbiFunction[]).filter((entry) => entry.type === "function");

const one = async (snippet: Snippet) => {
  const built = await buildSnippet(snippet);
  const [only] = built.lenses;
  if (!only || built.lenses.length !== 1) throw new Error("the snippet holds one lens");
  return only;
};

describe("the vertical slice", () => {
  const SLICE = `import { lens, uint128, uint256 } from "${PACKAGE}";

export const doubled = lens({
  double(x: uint128): uint256 {
    return uint256(x) * 2n;
  },
});
`;

  it("prints a contract named like the const, with one external view function read from the method", async () => {
    const built = await one(SLICE);
    expect(built.resolved.name).toBe("doubled");
    expect(built.printed.solidity).toBe(`// SPDX-License-Identifier: UNLICENSED
pragma solidity ^0.8.0;

contract doubled {
    function double(uint128 x) external view returns (uint256) {
        return uint256(x) * 2;
    }
}
`);
    expect(built.artifact.abi).toEqual([
      {
        type: "function",
        name: "double",
        stateMutability: "view",
        inputs: [{ name: "x", type: "uint128", internalType: "uint128" }],
        outputs: [{ name: "", type: "uint256", internalType: "uint256" }],
      },
    ]);
  });

  it("is rewritten to its compiled lens: the build's artifact, and the method's name", async () => {
    const compiled = (code: string) => {
      const result = transformSync(code, FILE, HOST, { cache: false });
      if (!result) throw new Error("the module holds a lens");
      const call = /__viemDlcCompiledLens\((\{.*\})\)/.exec(result.code);
      if (!call?.[1]) throw new Error("the lens was replaced by a compiled lens");
      return { code: result.code, value: JSON.parse(call[1]) as Record<string, unknown> };
    };
    const written = compiled(SLICE);
    const { artifact } = await one(SLICE);
    // Beside what the build compiled, the method's name, which each() reads.
    expect(written.value).toEqual({
      name: "doubled",
      abi: artifact.abi,
      bytecode: artifact.bytecode,
      immutables: [],
      method: "double",
    });
    expect(Object.keys(written.value)).toEqual(["name", "abi", "bytecode", "immutables", "method"]);
    expect(written.value).toMatchObject({ name: "doubled", immutables: [] });
    // Nothing of the lens is left but its compiled value, and every line is on its line.
    expect(written.code).toMatch(/^export const doubled = \/\*#__PURE__\*\/ __viemDlcCompiledLens\(/m);
    expect(written.code).not.toMatch(/x: uint128|uint256\(x\)|lens\(|lens,/);
    expect(written.code).toContain(`import { compiledLens as __viemDlcCompiledLens } from "${PACKAGE}";`);
    expect(written.code.split("\n")).toHaveLength(SLICE.split("\n").length);
  });
});

describe("the same lens in TypeScript and in Solidity written by hand", () => {
  const IMPORTS = `import { address, iface, internal, lens, pure, require, Struct, uint8, uint256, view } from "${PACKAGE}";`;
  const DECLARATIONS = `${IMPORTS}

const WAD = 10n ** 18n;

class Quote extends Struct({ decimals: uint8, price: uint256, feed: address }) {}

const mulDivDown = internal(pure(uint256, uint256, uint256).returns(uint256), (x, y, d) => (x * y) / d);
`;

  const QUOTE = `
struct Quote {
    uint8 decimals;
    uint256 price;
    address feed;
}
`;

  interface Case {
    functionName: string;
    written: string;
    /** The Solidity a person writes for `written`. */
    solidity: string;
    calls: readonly { args: readonly unknown[]; reverts?: boolean }[];
  }
  const FEED = "0x52908400098527886E0F7030069857D2E4169EE7";
  const cases: Record<string, Case> = {
    "arithmetic, a require and an overflow": {
      functionName: "scale",
      written: `${DECLARATIONS}
export const scaled = lens({
  scale(x: uint256, y: uint256): uint256 {
    require(y != 0n, "zero");
    return x * y;
  },
});`,
      solidity: `
contract scaled {
    function scale(uint256 x, uint256 y) external view returns (uint256) {
        require(y != 0, "zero");
        return x * y;
    }
}
`,
      calls: [
        { args: [3n, 7n] },
        { args: [0n, 1n] },
        { args: [3n, 0n], reverts: true },
        { args: [2n ** 255n, 2n], reverts: true },
      ],
    },
    "a uint8 in and a uint8 out": {
      functionName: "next",
      written: `${DECLARATIONS}
export const stepped = lens({
  next(x: uint8): uint8 {
    return x + 1n;
  },
});`,
      solidity: `
contract stepped {
    function next(uint8 x) external view returns (uint8) {
        return x + 1;
    }
}
`,
      calls: [{ args: [0] }, { args: [254] }, { args: [255], reverts: true }],
    },
    "a struct returned, through a helper and a module constant": {
      functionName: "quote",
      written: `${DECLARATIONS}
export const quoted = lens({
  quote(decimals: uint8, assets: uint256, price: uint256, feed: address): Quote {
    const o = new Quote();
    o.decimals = decimals + 1n;
    o.price = mulDivDown(assets, price, WAD);
    o.feed = feed;
    return o;
  },
});`,
      solidity: `${QUOTE}
contract quoted {
    function quote(uint8 decimals, uint256 assets, uint256 price, address feed) external view returns (Quote memory) {
        Quote memory o;
        o.decimals = decimals + 1;
        o.price = mulDivDown(assets, price, 10 ** 18);
        o.feed = feed;
        return o;
    }

    function mulDivDown(uint256 x, uint256 y, uint256 d) internal pure returns (uint256) {
        return (x * y) / d;
    }
}
`,
      calls: [
        { args: [17, 3n * 10n ** 18n, 2000n * 10n ** 18n, FEED] },
        { args: [255, 1n, 1n, FEED], reverts: true },
        { args: [0, 2n ** 255n, 2n, FEED], reverts: true },
      ],
    },
    "a struct taken, and an interface called": {
      functionName: "balance",
      written: `${DECLARATIONS}
const IERC20 = iface({ balanceOf: view(address).returns(uint256) });

export const balances = lens({
  balance(q: Quote, holder: address): uint256 {
    return IERC20(q.feed).balanceOf(holder) + q.price;
  },
});`,
      solidity: `${QUOTE}
interface IERC20 {
    function balanceOf(address) external view returns (uint256);
}

contract balances {
    function balance(Quote calldata q, address holder) external view returns (uint256) {
        return IERC20(q.feed).balanceOf(holder) + q.price;
    }
}
`,
      // No token is deployed at the feed, so the call reverts as Solidity reverts a call to no code.
      calls: [{ args: [{ decimals: 6, price: 1n, feed: FEED }, FEED], reverts: true }],
    },
  };

  for (const [name, { functionName, written, solidity, calls }] of Object.entries(cases)) {
    it(`${name}: the same Solidity and the same ABI function entries`, async () => {
      const [fromMethod, pair] = [await one(written), await compilePair({ ts: written, solidity })];
      expect(functionsOf(fromMethod.artifact.abi)).toEqual(functionsOf(pair.handwritten.abi));
      expect(functionsOf(fromMethod.artifact.abi).map((entry) => entry.name)).toEqual([functionName]);
      expectSameAst(pair);
    });

    it.skipIf(!requireAnvil())(`${name}: the same bytes returned, and the same bytes reverted with`, async () => {
      const [fromMethod, pair] = [await one(written), await compilePair({ ts: written, solidity })];
      const [method, handwritten] = [
        await evm().deploy(fromMethod.artifact.bytecode),
        await evm().deploy(pair.handwritten.bytecode),
      ];
      for (const call of calls) {
        const data = encodeFunctionData({ abi: pair.handwritten.abi, functionName, args: call.args });
        const outcome = await evm().call(method, data);
        expect(outcome, String(call.args)).toEqual(await evm().call(handwritten, data));
        expect(outcome.status, String(call.args)).toBe(call.reverts ? "revert" : "success");
      }
    });
  }

  it.skipIf(!requireAnvil())("the uint8 overflow reverts with Solidity's panic", async () => {
    const { written, functionName } = cases["a uint8 in and a uint8 out"] as Case;
    const built = await one(written);
    const deployed = await evm().deploy(built.artifact.bytecode);
    const data = encodeFunctionData({ abi: built.artifact.abi, functionName, args: [255] });
    // Panic(0x11): arithmetic overflow.
    expect(await evm().call(deployed, data)).toEqual({ status: "revert", data: `0x4e487b71${"11".padStart(64, "0")}` });
  });
});

describe("what a signature is read from", () => {
  it("an aliased import of lens, and types read off a namespace import", async () => {
    const built = await one(`import { lens as view1 } from "${PACKAGE}";
import * as sol from "${PACKAGE}";

export const flagged = view1({
  flag(on: sol.bool, label: string, live: boolean): sol.uint8 {
    sol.require(live, label);
    return on ? sol.uint8(1n) : sol.uint8(0n);
  },
});`);
    expect(functionsOf(built.artifact.abi)).toMatchObject([
      {
        name: "flag",
        inputs: [{ type: "bool" }, { type: "string" }, { type: "bool" }],
        outputs: [{ type: "uint8" }],
      },
    ]);
  });

  it("lens read off a namespace import, at any depth of the module", async () => {
    const built = await one(`import * as sol from "${PACKAGE}";

export function make() {
  const nested = sol.lens({
    id(x: sol.uint256): sol.uint256 {
      return x;
    },
  });
  return nested;
}`);
    expect(built.resolved.name).toBe("nested");
  });

  it("a struct class of another module, by a value, a type, a default and a namespace import", async () => {
    const structs = `import { Struct, uint8, uint256 } from "${PACKAGE}";
export class Quote extends Struct({ decimals: uint8, price: uint256 }) {}
export class Pair extends Struct({ base: uint256, quote: uint256 }) {}
export class Range extends Struct({ low: uint256, high: uint256 }) {}
export default class Limit extends Struct({ cap: uint256 }) {}`;
    const built = await one({
      "lens.ts": `import { lens, uint256 } from "${PACKAGE}";
import { Quote } from "./structs.js";
import type { Pair } from "./structs.js";
import * as structs from "./structs.js";
import type Limit from "./structs.js";

export const summed = lens({
  sum(q: Quote, p: Pair, r: structs.Range, l: Limit): Quote {
    const o = new Quote();
    o.price = q.price + p.base + r.low + l.cap;
    return o;
  },
});`,
      "structs.ts": structs,
    });
    expect(built.printed.solidity).toContain(
      "function sum(Quote calldata q, Pair calldata p, Range calldata r, Limit calldata l) external view returns (Quote memory) {",
    );
    expect(functionsOf(built.artifact.abi)[0]?.inputs.map((input) => input.internalType)).toEqual([
      "struct Quote",
      "struct Pair",
      "struct Range",
      "struct Limit",
    ]);
  });

  it("a name a parameter of the surrounding code shares with lens is ordinary code", async () => {
    await expect(
      buildSnippet(`import { uint8 } from "${PACKAGE}";
export const call = (lens: (methods: object) => unknown) => {
  const made = lens({ f(x: uint8): uint8 { return x; } });
  return made;
};`),
    ).rejects.toThrow("the snippet holds no lens");
  });

  it("solc's advice to restrict the method to pure is not passed on, and every other warning is", async () => {
    const warned = async (code: string) => {
      const warnings: LensDiagnostic[] = [];
      await build(code, FILE, { ...HOST, warn: (warning) => warnings.push(warning) }, { cache: false });
      return warnings.map((warning) => warning.message).sort();
    };
    const body = "{\n    const unusedLocal = x;\n    return x;\n  }";
    expect(
      await warned(
        `import { lens, uint256 } from "${PACKAGE}";\nexport const same = lens({\n  id(x: uint256): uint256 ${body},\n});`,
      ),
    ).toEqual(["Unused local variable."]);
  });
});

describe("the integer-width trap", () => {
  const trap = (body: string) => `import { lens, uint8, uint256 } from "${PACKAGE}";

export const widened = lens({
  widen(x: uint8): uint256 {
    ${body}
  },
});`;

  it("const wide: uint256 = x, with x a uint8, is refused at the annotation, with the conversion to write", async () => {
    const code = trap("const wide: uint256 = x;\n    return wide + 1n;");
    await expectRejection(code, {
      message:
        "this annotation names uint256, and a local takes the type of its initializer, which is uint8: an annotation converts nothing. Convert the value instead, as in const wide = uint256(…)",
      ...positionIn(code, "uint256 = x"),
    });
  });

  it.skipIf(!requireAnvil())("const wide = uint256(x) returns 256 at x = 255, read through viem", async () => {
    const built = await one(trap("const wide = uint256(x);\n    return wide + 1n;"));
    expect(built.printed.solidity).toContain("uint256 wide = uint256(x);");
    // The lens at the top of this file is that module's lens.
    expect(widened.abi).toEqual(built.artifact.abi);
    const result = await evm().client.readContract({ ...widened.with(), functionName: "widen", args: [255] });
    expect(result).toBe(256n);
  });
});

describe("a lens written in this file, compiled by the Vite plugin and read through viem", () => {
  it("is its compiled lens: named like its const, with the ABI its annotations declare", () => {
    expect(stepped.name).toBe("stepped");
    expect(stepped.bytecode).toMatch(/^0x60[0-9a-f]+$/);
    expect(stepped.abi).toEqual([
      {
        type: "function",
        name: "next",
        stateMutability: "view",
        inputs: [{ name: "x", type: "uint8", internalType: "uint8" }],
        outputs: [{ name: "", type: "uint8", internalType: "uint8" }],
      },
    ]);
    expect(Object.keys(stepped.with())).toEqual(["abi", "address", "factory", "factoryData"]);
  });

  it.skipIf(!requireAnvil())("a uint8 result is a JavaScript number, as viem decodes it", async () => {
    const result = await evm().client.readContract({ ...stepped.with(), functionName: "next", args: [254] });
    expect(result).toBe(255);
    expect(typeof result).toBe("number");
  });

  it.skipIf(!requireAnvil())("x + 1 follows Solidity's rules: it reverts at 255", async () => {
    await expect(evm().client.readContract({ ...stepped.with(), functionName: "next", args: [255] })).rejects.toThrow(
      /overflow|0x11/i,
    );
  });
});

/** [what is refused, the module, the text the error points at, the message] */
type Rejection = readonly [name: string, code: string, at: string, message: string];

const reject = (rejections: readonly Rejection[]) => {
  for (const [name, code, at, message] of rejections)
    it(name, async () => {
      const diagnostic = await expectRejection(code, { message, ...positionIn(code, at), source: "transform" });
      expect(diagnostic.message).toBe(message);
    });
};

const TYPES = `import { lens, Struct, uint8, uint256 } from "${PACKAGE}";`;
/** A module whose lens is lens(argument). */
const lensOf = (argument: string) => `${TYPES}\nexport const made = lens(${argument});\n`;
/** A module whose lens has the one member written. */
const member = (written: string) => lensOf(`{\n  ${written}\n}`);

describe("a lens that is not one method, written as a method, is refused where it is written", () => {
  const ONE =
    "a lens has exactly one method, written as a method: const name = lens({ method(x: uint256): uint256 { … } })";
  const AS_METHOD =
    "the method of a lens is written as a method, name(x: uint256): uint256 { … }, not as an arrow function, a function expression or another value under a key";
  const LITERAL = "lens(…) takes an object literal written in place, with one method";
  const ACCESSOR = "the method of a lens is a method, not a getter or a setter";
  const PLAIN_CALL = "the method of a lens cannot be async or a generator";
  reject([
    ["no method", lensOf("{}"), "{}", ONE],
    [
      "more than one method",
      lensOf("{\n  first(x: uint8): uint8 { return x; },\n  second(x: uint8): uint8 { return x; },\n}"),
      "second(x",
      ONE,
    ],
    ["no argument", lensOf(""), "lens()", LITERAL],
    [
      "an argument that is not an object literal",
      `${TYPES}\nconst methods = { f(x: uint8): uint8 { return x; } };\nexport const made = lens(methods);\n`,
      "methods)",
      LITERAL,
    ],
    [
      "a third argument",
      lensOf("{}, { f(x: uint8): uint8 { return x; } }, { extra: true }"),
      "{ extra",
      "lens(…) takes 2 arguments, and this is one more",
    ],
    [
      "an object that holds no method, given after the method",
      lensOf("{ f(x: uint8): uint8 { return x; } }, { extra: true }"),
      "extra: true",
      AS_METHOD,
    ],
    [
      "a spread",
      `${TYPES}\nconst methods = { f(x: uint8): uint8 { return x; } };\nexport const made = lens({ ...methods });\n`,
      "...methods",
      "a lens cannot spread another object into its methods: its one method is written in place",
    ],
    [
      "a computed key",
      `${TYPES}\nconst key = "f";\nexport const made = lens({ [key](x: uint8): uint8 { return x; } });\n`,
      "key](x",
      "the method of a lens has a plain name, not a computed key: the name is the entry point's",
    ],
    ["a numeric key", member("7(x: uint8): uint8 { return x; },"), "7(x", "the method of a lens has a plain name"],
    ["a getter", member("get f(): uint8 { return uint8(1n); },"), "get f", ACCESSOR],
    ["a setter", member("set f(x: uint8) {},"), "set f", ACCESSOR],
    ["an async method", member("async f(x: uint8): Promise<uint8> { return x; },"), "async f", PLAIN_CALL],
    ["a generator method", member("*f(x: uint8): Generator<uint8> { yield x; },"), "*f", PLAIN_CALL],
    ["an arrow function under a key", member("f: (x: uint8): uint8 => x,"), "f: (x", AS_METHOD],
    [
      "a function expression under a key",
      member("f: function (x: uint8): uint8 { return x; },"),
      "f: function",
      AS_METHOD,
    ],
    [
      "a shorthand property",
      `${TYPES}\nconst f = (x: uint8): uint8 => x;\nexport const made = lens({ f });\n`,
      "f });",
      AS_METHOD,
    ],
  ]);
});

describe("a lens that is not the direct initializer of a const is refused where it is written", () => {
  const DIRECT = "lens(…) is the direct initializer of a const, whose name is the contract's: const name = lens({ … })";
  const METHOD = "{ f(x: uint8): uint8 { return x; } }";
  reject([
    ["a let", `${TYPES}\nexport let made = lens(${METHOD});\n`, "lens({", DIRECT],
    ["an expression of its own", `${TYPES}\nlens(${METHOD});\n`, "lens({", DIRECT],
    ["a default export", `${TYPES}\nexport default lens(${METHOD});\n`, "lens({", DIRECT],
    ["an argument of a call", `${TYPES}\nexport const made = Object.freeze(lens(${METHOD}));\n`, "lens({", DIRECT],
    ["a property of an object", `${TYPES}\nexport const lenses = { made: lens(${METHOD}) };\n`, "lens({", DIRECT],
    ["a member read off it", `${TYPES}\nexport const abi = lens(${METHOD}).abi;\n`, "lens({", DIRECT],
    ["a destructuring", `${TYPES}\nexport const { abi } = lens(${METHOD});\n`, "lens({", DIRECT],
    [
      "a const whose name Solidity reserves",
      `${TYPES}\nexport const mapping = lens(${METHOD});\n`,
      "mapping",
      '"mapping" is a reserved word in Solidity, so it cannot be used as a name',
    ],
  ]);

  it("a const initialized through parentheses, as and satisfies is still its direct initializer", async () => {
    const built = await one(`${TYPES}\nexport const made = (lens(${METHOD}) as unknown) satisfies unknown;\n`);
    expect(built.resolved.name).toBe("made");
  });
});

describe("a use of lens that is not a call in place is refused where it is written", () => {
  const SHAPE =
    "lens is called in place with its one method, as const name = lens({ method(x: uint256): uint256 { … } }): used in any other way, a lens is not compiled";
  reject([
    ["lens under another name", `${TYPES}\nexport const make = lens;\n`, "lens;", SHAPE],
    ["lens passed to a function", `${TYPES}\nexport const made = [1].map(lens as never);\n`, "lens as", SHAPE],
    ["lens exported", `${TYPES}\nexport { lens };\n`, "lens };", SHAPE],
    ["lens re-exported from the package", `export { lens } from "${PACKAGE}";\n`, "lens }", SHAPE],
    [
      "lens re-exported from the package under another name",
      `export { lens as make } from "${PACKAGE}";\n`,
      "lens as",
      SHAPE,
    ],
    [
      "lens read off a namespace import and kept",
      `import * as sol from "${PACKAGE}";\nexport const make = sol.lens;\n`,
      "sol.lens",
      SHAPE,
    ],
    [
      "a lens read as a value by another lens",
      `${TYPES}\nconst inner = lens({ f(x: uint8): uint8 { return x; } });\nexport const outer = lens({ g(x: uint8): uint8 { return inner.abi ? x : x; } });\n`,
      "inner.abi",
      '"f" is a helper and cannot be used as a value here',
    ],
  ]);
});

describe("a signature that cannot be read from the method is refused where it is written", () => {
  const ANNOTATED =
    "A parameter and the return value of a lens method are each annotated with an elementary type of the package, such as uint256, a struct class, or array<T> for an array of T, several return values with a tuple of them, such as [uint256, bool], and none with void";
  const AS_WRITTEN =
    "The entry point's signature is read from the method as it is written, before a compiler erases its types.";
  const NO_TYPE = `this annotation names no type a lens method can declare. ${ANNOTATED}`;
  const NO_WIDTH = (name: string) =>
    `${name} has no width, so it names no Solidity type. Name the type, such as uint256. ${ANNOTATED}`;
  const PLAIN = "a parameter of a lens method is a plain name with its type, as in x: uint256";
  reject([
    [
      "a parameter with no annotation",
      member("f(x: uint8, bare): uint8 { return x; },"),
      "bare",
      `the parameter "bare" has no type annotation. ${AS_WRITTEN} ${ANNOTATED}`,
    ],
    [
      "no return annotation",
      member("f(x: uint8) { return x; },"),
      "f(x",
      `the method "f" has no return type annotation. ${AS_WRITTEN} ${ANNOTATED}`,
    ],
    [
      "an optional parameter",
      member("f(x?: uint8): uint8 { return x!; },"),
      "x?",
      'the parameter "x" cannot be optional',
    ],
    ["a parameter with a default", member("f(x: uint8 = 1n): uint8 { return x; },"), "x: uint8 = 1n", PLAIN],
    ["a rest parameter", member("f(...xs: uint8[]): uint8 { return xs[0]!; },"), "...xs", PLAIN],
    ["a destructured parameter", member("f({ x }: { x: uint8 }): uint8 { return x; },"), "{ x }", PLAIN],
    ["a this parameter", member("f(this: void, x: uint8): uint8 { return x; },"), "this: void", PLAIN],
    [
      "a type parameter",
      member("f<T extends uint8>(x: T): uint8 { return x; },"),
      "<T extends",
      "the method of a lens takes no type parameter",
    ],
    ["a bigint parameter", member("f(x: bigint): uint256 { return x; },"), "bigint", NO_WIDTH("bigint")],
    ["a number returned", member("f(x: uint8): number { return Number(x); },"), "number", NO_WIDTH("number")],
    ["a void parameter", member("f(x: void): uint8 { return uint8(1n); },"), "void", NO_TYPE],
    [
      "an array type",
      member("f(xs: uint8[]): uint8 { return xs[0]!; },"),
      "uint8[]",
      `uint8[] is a JavaScript array, which a lens has none of: an array of T is annotated array<T>, the type array(T, n) makes. ${ANNOTATED}`,
    ],
    [
      "one value returned as a tuple",
      member("f(x: uint8): [uint8] { return [x]; },"),
      "[uint8]",
      "several return values are annotated as a tuple of two or more, such as [uint256, bool]; one value is annotated without the brackets",
    ],
    ["a type with a type argument", member("f(x: Array<uint8>): uint8 { return x[0]!; },"), "Array<uint8>", NO_TYPE],
    ["a union", member("f(x: uint8 | uint256): uint256 { return x; },"), "uint8 | uint256", NO_TYPE],
    [
      "a type alias, which is not followed",
      `${TYPES}\ntype Amount = uint256;\nexport const made = lens({ f(x: Amount): uint256 { return x; } });\n`,
      "Amount)",
      NO_TYPE,
    ],
    [
      "an interface of TypeScript",
      `${TYPES}\ninterface Amount { value: uint256 }\nexport const made = lens({ f(x: Amount): uint256 { return x.value; } });\n`,
      "Amount)",
      NO_TYPE,
    ],
    [
      "a package type the module declares again",
      `${TYPES}\ntype uint8 = string;\nexport const made = lens({ f(x: uint8): uint256 { return uint256(1n); } });\n`,
      "uint8):",
      NO_TYPE,
    ],
    [
      "a name the surrounding code declares as another type",
      `${TYPES}\nexport function make() {\n  type uint8 = bigint;\n  const made = lens({ f(x: uint8): uint256 { return x; } });\n  return made;\n}\n`,
      "uint8):",
      NO_TYPE,
    ],
    ["a global type", member("f(x: Date): uint256 { return uint256(1n); },"), "Date", NO_TYPE],
    [
      "a module constant used as a type",
      `${TYPES}\nconst WAD = 10n ** 18n;\nexport const made = lens({ f(x: WAD): uint256 { return x; } });\n`,
      "WAD)",
      NO_TYPE,
    ],
    [
      "a name off a namespace that is no namespace import",
      `${TYPES}\nnamespace types { export type Amount = uint256 }\nexport const made = lens({ f(x: types.Amount): uint256 { return x; } });\n`,
      "types.Amount)",
      NO_TYPE,
    ],
    [
      "a class that is no struct",
      `${TYPES}\nclass Plain {}\nexport const made = lens({ f(x: Plain): uint256 { return uint256(1n); } });\n`,
      "class Plain",
      'class "Plain" does not extend Struct({ … })',
    ],
    [
      "a method whose name Solidity reserves",
      member("mapping(x: uint8): uint8 { return x; },"),
      "mapping(x",
      '"mapping" is a reserved word in Solidity, so it cannot be used as a name',
    ],
    [
      "this",
      member("f(x: uint8): uint8 { return this.f(x); },"),
      "this.f",
      "the method of a lens cannot use this: a lens calls another by its name, and a try around that call makes it external",
    ],
  ]);

  it("a package export that is no type is refused at the annotation", async () => {
    const code = `import * as sol from "${PACKAGE}";\nexport const made = sol.lens({ f(x: sol.Sig): sol.uint8 { return sol.uint8(1n); } });\n`;
    await expectRejection(code, {
      message: `"Sig" is not something a lens can use from ${PACKAGE}`,
      ...positionIn(code, "sol.Sig"),
    });
  });

  // What a compiler leaves of the module has no annotation to read: the build stops, and never guesses.
  it("a module whose types a compiler already erased is refused at the first parameter", async () => {
    const { lens: erased } = emitJavaScript({
      lens: `${TYPES}\nexport const made = lens({\n  f(x: uint8): uint256 {\n    return uint256(x);\n  },\n});\n`,
    });
    expect(erased).not.toContain("uint8)");
    await expectRejection(erased, {
      message: `the parameter "x" has no type annotation. ${AS_WRITTEN}`,
      ...positionIn(erased, "x)"),
    });
  });

  it("a struct declared in the module is found from the annotation alone", async () => {
    const built = await one(`${TYPES}
class Quote extends Struct({ decimals: uint8, price: uint256 }) {}
export const priced = lens({
  price(q: Quote): uint256 {
    return q.price;
  },
});`);
    expect(built.printed.solidity).toContain("struct Quote {");
    expect(built.printed.solidity).toContain("function price(Quote calldata q) external view returns (uint256) {");
  });
});
