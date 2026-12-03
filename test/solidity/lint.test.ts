/**
 * The calls a lens body makes to plain JavaScript functions, as the lint rule finds them, and the one
 * judgement it shares with the build.
 *
 * Every call the rule reports is one the build refuses on its own: each case below that expects a
 * report also runs the build, with no lint anywhere, and expects its refusal.
 */
import path from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { plainFunction } from "../../src/solidity/build/call-target.js";
import { parseModule } from "../../src/solidity/build/index.js";
import { refusedCalls } from "../../src/solidity/build/lint.js";
import { moduleLoader } from "../../src/solidity/build/transform.js";
import type { SourceModule } from "../../src/solidity/build/types.js";

import { buildSnippet, expectRejection, positionIn } from "./helpers/harness.js";

const DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), "__fixtures__");
const PACKAGE = "@morpho-org/viem-dlc/solidity";

/** The rule's reading of a snippet whose modules exist only in memory. The first module holds the lens. */
const lint = (
  snippet: Readonly<Record<string, string>>,
  resolveImport?: (specifier: string, importer: string) => string | undefined,
) => {
  const files = new Map(Object.entries(snippet).map(([name, code]) => [path.join(DIR, name), code]));
  const [[file, code]] = [...files] as [[string, string]];
  const parsed = new Map<string, SourceModule>();
  const module = parseModule(file, code);
  parsed.set(file, module);
  const loader = moduleLoader({
    resolveImport:
      resolveImport ??
      ((specifier, importer) => {
        const base = path.resolve(path.dirname(importer), specifier);
        return [base, base.replace(/\.js$/, ".ts")].find((candidate) => files.has(candidate));
      }),
    readFile: (name) => files.get(name) as string,
    parsed,
    onLoad() {},
    onManifest() {},
    lens: () => undefined,
  });
  return refusedCalls(module, loader).map((call) => ({
    kind: call.kind,
    lens: call.lens,
    callee: call.callee,
    message: call.message,
    text: code.slice(call.node.start, call.node.end),
    ...positionIn(code, code.slice(call.node.start)),
  }));
};

const MATH = `import { internal, pure, uint256 } from "${PACKAGE}";
export const WAD = 10n ** 18n;
export const mulWad = internal(pure(uint256, uint256).returns(uint256), (x, y) => (x * y) / WAD);
export function mulWadPlain(x: uint256, y: uint256): uint256 {
  return uint256((x * y) / WAD);
}
export const halfPlain = (x: uint256): uint256 => uint256(x / 2n);
`;

/** A lens module: its imports and module-level text, and the body of its one entry point. */
const lens = (head: string, body: string) => `import { contract, pure, uint256 } from "${PACKAGE}";
${head}
export const ShareLens = contract("ShareLens", { toAssets: pure(uint256, uint256).returns(uint256) }).implementation({
  toAssets(shares, price) {
    ${body}
  },
});
`;

const plain = (callee: string) =>
  `"${callee}" is a plain JavaScript function, which a lens cannot call. Declare it with internal(…), or move its logic into the lens.`;
const unresolved = (callee: string, reason: string) =>
  `The build cannot tell what "${callee}" is, and refuses this call: ${reason}. A lens calls only what the build reads from source: internal(…) helpers, interface and library functions, and the package's built-ins.`;

describe("plainFunction: the judgement the build and the rule share", () => {
  const bindings = parseModule(
    path.join(DIR, "kinds.ts"),
    `import { internal, pure, uint256 } from "${PACKAGE}";
import { other } from "./other.js";
function declared(x: bigint) { return x; }
export function exported(x: bigint) { return x; }
const arrow = (x: bigint) => x;
const expression = function (x: bigint) { return x; };
const wrapped = ((x: bigint) => x) as (x: bigint) => bigint;
let reassigned = (x: bigint) => x;
const helper = internal(pure(uint256).returns(uint256), (x) => x);
const WAD = 10n ** 18n;
const called = arrow(1n);
let later: bigint;
class Shape {}
`,
  ).bindings;
  const of = (name: string) => {
    const binding = bindings.get(name);
    if (!binding) throw new Error(`no binding ${name}`);
    return plainFunction(binding);
  };

  it.each(["declared", "exported"])("a function declaration is a plain function: %s", (name) => {
    expect(of(name)).toBe("declaration");
  });

  it.each(["arrow", "expression", "wrapped", "reassigned"])(
    "a variable initialized with a function written in place is a plain function: %s",
    (name) => {
      expect(of(name)).toBe("expression");
    },
  );

  it.each(["helper", "WAD", "called", "later", "Shape", "other", "internal"])("anything else is not: %s", (name) => {
    expect(of(name)).toBeUndefined();
  });
});

describe("refusedCalls: a call to a plain function is reported at the call, and the build refuses it too", () => {
  /** [what is called, the modules, the calls reported, the build's own refusal: message, where, and in which file] */
  const cases: readonly (readonly [
    name: string,
    modules: Readonly<Record<string, string>>,
    calls: readonly (readonly [kind: "plain" | "unresolved", callee: string, text: string, message: string])[],
    build: readonly [message: string, at: string, file: string],
  ])[] = [
    [
      "a plain function imported directly",
      {
        "lens.ts": lens('import { mulWadPlain } from "./math.js";', "return mulWadPlain(shares, price);"),
        "math.ts": MATH,
      },
      [["plain", "mulWadPlain", "mulWadPlain(shares, price)", plain("mulWadPlain")]],
      [
        '"mulWadPlain" is a plain function; wrap it in internal(…) to call it from a lens',
        "function mulWadPlain",
        "math.ts",
      ],
    ],
    [
      "the same function under another name, through export { … } from",
      {
        "lens.ts": lens('import { scale } from "./barrel.js";', "return scale(shares, price);"),
        "barrel.ts": 'export { mulWadPlain as scale } from "./math.js";\n',
        "math.ts": MATH,
      },
      [["plain", "scale", "scale(shares, price)", plain("scale")]],
      [
        '"mulWadPlain" is a plain function; wrap it in internal(…) to call it from a lens',
        "function mulWadPlain",
        "math.ts",
      ],
    ],
    [
      "the same function through export *",
      {
        "lens.ts": lens('import { mulWadPlain } from "./barrel.js";', "return mulWadPlain(shares, price);"),
        "barrel.ts": 'export * from "./math.js";\n',
        "math.ts": MATH,
      },
      [["plain", "mulWadPlain", "mulWadPlain(shares, price)", plain("mulWadPlain")]],
      [
        '"mulWadPlain" is a plain function; wrap it in internal(…) to call it from a lens',
        "function mulWadPlain",
        "math.ts",
      ],
    ],
    [
      "the same function read off a namespace",
      {
        "lens.ts": lens('import * as math from "./math.js";', "return math.mulWadPlain(shares, price);"),
        "math.ts": MATH,
      },
      [["plain", "math.mulWadPlain", "math.mulWadPlain(shares, price)", plain("math.mulWadPlain")]],
      [
        '"mulWadPlain" is a plain function; wrap it in internal(…) to call it from a lens',
        "function mulWadPlain",
        "math.ts",
      ],
    ],
    [
      "a function declared in the lens's own module",
      {
        "lens.ts": lens(
          "function double(x: uint256): uint256 { return uint256(x * 2n); }",
          "return double(shares) * price;",
        ),
      },
      [["plain", "double", "double(shares)", plain("double")]],
      ['"double" is a plain function; wrap it in internal(…) to call it from a lens', "function double", "lens.ts"],
    ],
    [
      "a const holding an arrow function",
      {
        "lens.ts": lens('import { halfPlain } from "./math.js";', "return halfPlain(shares) * price;"),
        "math.ts": MATH,
      },
      [["plain", "halfPlain", "halfPlain(shares)", plain("halfPlain")]],
      ["this expression cannot be part of a constant a lens reads", "(x: uint256): uint256 =>", "math.ts"],
    ],
    [
      "a const holding a function expression",
      {
        "lens.ts": lens(
          "const double = function (x: uint256): uint256 { return uint256(x * 2n); };",
          "return double(shares) * price;",
        ),
      },
      [["plain", "double", "double(shares)", plain("double")]],
      ["this expression cannot be part of a constant a lens reads", "function (x: uint256)", "lens.ts"],
    ],
    [
      "every call of a body, one inside the arguments of another",
      {
        "lens.ts": lens(
          'import { halfPlain, mulWad, mulWadPlain } from "./math.js";',
          "const half = halfPlain(shares);\n    return mulWadPlain(mulWad(half, price), halfPlain(price));",
        ),
        "math.ts": MATH,
      },
      [
        ["plain", "halfPlain", "halfPlain(shares)", plain("halfPlain")],
        ["plain", "mulWadPlain", "mulWadPlain(mulWad(half, price), halfPlain(price))", plain("mulWadPlain")],
        ["plain", "halfPlain", "halfPlain(price)", plain("halfPlain")],
      ],
      ["this expression cannot be part of a constant a lens reads", "(x: uint256): uint256 =>", "math.ts"],
    ],
    [
      "an import that names no file",
      { "lens.ts": lens('import { clamp } from "./missing.js";', "return clamp(shares, price);") },
      [
        [
          "unresolved",
          "clamp",
          "clamp(shares, price)",
          unresolved("clamp", `cannot resolve "./missing.js" from ${path.join(DIR, "lens.ts")}`),
        ],
      ],
      ['cannot resolve "./missing.js" from', "clamp }", "lens.ts"],
    ],
    [
      "a name the module it is imported from does not export",
      {
        "lens.ts": lens('import { clamp } from "./math.js";', "return clamp(shares, price);"),
        "math.ts": MATH,
      },
      [
        [
          "unresolved",
          "clamp",
          "clamp(shares, price)",
          unresolved("clamp", `"clamp" is not exported by ${path.join(DIR, "math.ts")}`),
        ],
      ],
      ['"clamp" is not exported by', "clamp }", "lens.ts"],
    ],
    [
      "a member of a global",
      { "lens.ts": lens("", "return uint256(Math.max(shares, price));") },
      [
        [
          "unresolved",
          "Math.max",
          "Math.max(shares, price)",
          unresolved(
            "Math.max",
            '"Math" is not a module-level name. A lens can name its own parameters and locals, and module-level imports, constants, structs, interfaces, immutables, libraries and internal(…) helpers',
          ),
        ],
      ],
      ['"Math" is not a module-level name', "Math.max", "lens.ts"],
    ],
  ];

  it.each(cases)("%s", async (_, modules, calls, [message, at, file]) => {
    const code = modules["lens.ts"] as string;
    expect(lint(modules)).toEqual(
      calls.map(([kind, callee, text, reported]) => ({
        kind,
        lens: "ShareLens",
        callee,
        text,
        message: reported,
        ...positionIn(code, text),
      })),
    );
    // No lint runs here: the build stops on its own, where it always has.
    await expectRejection(modules, { message, ...positionIn(modules[file] as string, at), file });
  });

  it("a local of the code around a lens is reported with the build's reason, and the build refuses it", async () => {
    const code = `import { contract, pure, uint256 } from "${PACKAGE}";
export function make() {
  const double = (x: uint256): uint256 => uint256(x * 2n);
  return contract("ShareLens", { doubled: pure(uint256).returns(uint256) }).implementation({
    doubled: (x) => double(x),
  });
}
`;
    expect(lint({ "lens.ts": code })).toEqual([
      {
        kind: "unresolved",
        lens: "ShareLens",
        callee: "double",
        text: "double(x)",
        message: unresolved(
          "double",
          '"double" is a parameter or a local of the code around this lens, which a lens cannot capture. A lens can name its own parameters and locals, and module-level imports, constants, structs, interfaces, immutables, libraries and internal(…) helpers',
        ),
        ...positionIn(code, "double(x)"),
      },
    ]);
    await expectRejection(code, {
      message: '"double" is a parameter or a local of the code around this lens',
      ...positionIn(code, "double(x)"),
    });
  });

  it("each lens of a module is read, and a call is reported under its own", () => {
    const code = `import { contract, pure, uint256 } from "${PACKAGE}";
import { halfPlain, mulWad } from "./math.js";
export const A = contract("A", { f: pure(uint256).returns(uint256) }).implementation({ f: (x) => halfPlain(x) });
export const B = contract("B", { f: pure(uint256).returns(uint256) }).implementation({ f: (x) => mulWad(x, x) });
export const C = contract("C", { f: pure(uint256).returns(uint256) }).implementation({ f: (y) => halfPlain(y) });
`;
    expect(lint({ "lens.ts": code, "math.ts": MATH }).map(({ lens, text }) => ({ lens, text }))).toEqual([
      { lens: "A", text: "halfPlain(x)" },
      { lens: "C", text: "halfPlain(y)" },
    ]);
  });
});

describe("refusedCalls: what a lens may call, and what is no lens, is not reported", () => {
  const silent: readonly (readonly [name: string, modules: Readonly<Record<string, string>>, builds: boolean])[] = [
    [
      "an internal(…) helper imported under another name",
      {
        "lens.ts": lens('import { mulWad as scale } from "./math.js";', "return scale(shares, price);"),
        "math.ts": MATH,
      },
      true,
    ],
    [
      "an internal(…) helper through export * and off a namespace",
      {
        "lens.ts": lens('import * as math from "./barrel.js";', "return math.mulWad(shares, price);"),
        "barrel.ts": 'export * from "./math.js";\n',
        "math.ts": MATH,
      },
      true,
    ],
    [
      "a plain function called outside any lens",
      {
        "lens.ts": lens(
          'import { mulWad, mulWadPlain } from "./math.js";\nexport const preview = (a: uint256, b: uint256) => mulWadPlain(a, b);',
          "return mulWad(shares, price);",
        ),
        "math.ts": MATH,
      },
      true,
    ],
    [
      "built-ins, interface calls, a library, struct constructors and conversions",
      {
        "lens.ts": `import {
  abi, address, bytes32, contract, iface, keccak256, library, pure, require, Struct, uint8, uint256, view,
} from "${PACKAGE}";
import * as math from "./math.js";
class Position extends Struct({ shares: uint256, assets: uint256, decimals: uint8, id: bytes32 }) {}
const IERC20 = iface({ balanceOf: view(address).returns(uint256), decimals: view().returns(uint8) });
const IERC4626 = iface({ convertToAssets: view(uint256).returns(uint256) });
const Units = library("Units", { scaled: pure(uint256).returns(uint256) }).implementation({
  scaled: (x) => x * 2n,
});
export const VaultLens = contract("VaultLens", {
  positionOf: view(address, address).returns(Position),
}).implementation({
  positionOf(vault, owner) {
    require(vault !== address(0), "no vault");
    const position = new Position();
    const token = IERC20(vault);
    position.shares = token.balanceOf(owner);
    position.assets = math.mulWad(Units.scaled(IERC4626(vault).convertToAssets(position.shares)), uint256(math.WAD));
    position.decimals = IERC20(vault, { gas: 30000n }).decimals();
    position.id = keccak256(abi.encode(vault, uint256(Number(position.decimals))));
    return position;
  },
});
`,
        "math.ts": MATH,
      },
      true,
    ],
    ["a module with no lens", { "lens.ts": MATH }, false],
    [
      "a lens the build cannot find the shape of: the build reports that",
      {
        "lens.ts": `import { contract, pure, uint256 } from "${PACKAGE}";
const name = "ShareLens";
function double(x: uint256): uint256 { return uint256(x * 2n); }
export const ShareLens = contract(name, { f: pure(uint256).returns(uint256) }).implementation({ f: (x) => double(x) });
`,
      },
      false,
    ],
  ];

  it.each(silent)("%s", async (_, modules, builds) => {
    expect(lint(modules)).toEqual([]);
    if (builds) expect((await buildSnippet(modules)).lenses).toHaveLength(1);
  });

  it("an error that is not the build's own is not taken for an unresolved callee", () => {
    const modules = { "lens.ts": lens('import { clamp } from "./missing.js";', "return clamp(shares, price);") };
    expect(() =>
      lint(modules, () => {
        throw new Error("the resolver broke");
      }),
    ).toThrow("the resolver broke");
  });
});
