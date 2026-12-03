/**
 * Discovery: every use of the package's lens is a lens, or is refused. A use the transform would pass
 * over is one that reaches production uncompiled, and throws on first use.
 */
import path from "node:path";

import { describe, expect, it } from "vitest";

import { build, find, LensError, parseModule, transformSync } from "../../src/solidity/build/index.js";

import { emitJavaScript } from "./helpers/emit.js";
import { expectRejection, positionIn } from "./helpers/harness.js";

const PACKAGE = "@morpho-org/viem-dlc/solidity";
const FILE = path.join(import.meta.dirname, "__fixtures__", "lens.ts");
const HOST = { resolve: () => undefined, addDependency: () => {} };
const SHAPE = "lens is called in place with its one method";
const LITERAL = "lens(…) takes an object literal written in place, with one method";
const DIRECT = "lens(…) is the direct initializer of a const, whose name is the contract's";
/** A method, written in place. */
const METHOD = "{ read(): uint256 { return 1n; } }";

/** [what is refused, the module, where the error points, the module's file when it is not lens.ts] */
type Case = readonly [name: string, code: string, at: string, file?: string];

describe("a use of lens that is not a lens is refused where it is written", () => {
  const cases: readonly (readonly [name: string, code: string, at: string, message: string])[] = [
    [
      "a method and the lens in two statements",
      `import { lens, uint256 } from "${PACKAGE}";
const spec = ${METHOD};
export const Split = lens(spec);
`,
      "spec);",
      LITERAL,
    ],
    [
      "a method and the lens in two statements, off a namespace",
      `import * as sol from "${PACKAGE}";
const spec = { read(): sol.uint256 { return 1n; } };
export const Split = sol.lens(spec);
`,
      "spec);",
      LITERAL,
    ],
    [
      "a lens that is not the initializer of a const",
      `import { lens, uint256 } from "${PACKAGE}";
export const name = lens(${METHOD}).name;
`,
      "lens({",
      DIRECT,
    ],
    [
      "lens under another name",
      `import { lens, uint256 } from "${PACKAGE}";
const make = lens;
export const Aliased = make(${METHOD});
`,
      "lens;",
      SHAPE,
    ],
    [
      "lens passed to a function",
      `import { lens } from "${PACKAGE}";
export const made = [1, 2].map(lens);
`,
      "lens);",
      SHAPE,
    ],
    [
      "lens kept in an object",
      `import { lens } from "${PACKAGE}";
export const tools = { lens };
`,
      "lens };",
      SHAPE,
    ],
    [
      "lens exported, for another module to make a lens with",
      `import { lens } from "${PACKAGE}";
export { lens };
`,
      "lens };",
      SHAPE,
    ],
    [
      "lens exported under another name",
      `import { lens } from "${PACKAGE}";
export { lens as make };
`,
      "lens as make",
      SHAPE,
    ],
    [
      "lens exported straight from the package",
      `export { uint256, lens } from "${PACKAGE}";
`,
      "lens }",
      SHAPE,
    ],
    [
      "lens exported straight from the package under another name",
      `export { lens as make } from "${PACKAGE}";
`,
      "lens as make",
      SHAPE,
    ],
    [
      "lens as the default export",
      `import { lens } from "${PACKAGE}";
export default lens;
`,
      "lens;",
      SHAPE,
    ],
  ];
  for (const [name, code, at, message] of cases)
    it(`refuses ${name}`, async () => {
      await expectRejection(code, { message, ...positionIn(code, at), source: "transform" });
      // The same refusal where no host awaits: what the check command and the Node hook run.
      expect(() => transformSync(code, FILE, HOST, { cache: false })).toThrow(LensError);
    });
});

describe("an export * of the package is refused, so lens is only ever imported from the package", () => {
  const STAR = `export * from "${PACKAGE}" passes lens on to every module that imports from this one`;
  const stars = [
    ["every name of the package", `export * from "${PACKAGE}";\n`],
    ["the package as a namespace", `export * as dsl from "${PACKAGE}";\n`],
  ] as const;

  it.each(stars)("refuses a module that exports %s", async (_what, barrel) => {
    await expectRejection(barrel, { message: STAR, line: 1, column: 1, source: "transform" });
    expect(() => transformSync(barrel, FILE, HOST, { cache: false })).toThrow(LensError);
  });

  it.each(stars)("refuses it where a lens reads a name through a module that exports %s", async (_what, barrel) => {
    const lens = `import { lens } from "${PACKAGE}";
import * as names from "./barrel.js";
export const Lens = lens({ run(): names.uint256 { return 3n; } });
`;
    await expectRejection(
      { "lens.ts": lens, "barrel.ts": barrel },
      { message: STAR, line: 1, column: 1, file: "barrel.ts", source: "transform" },
    );
  });

  it("leaves a module that exports the package's types alone", async () => {
    const code = `export type * from "${PACKAGE}";\n`;
    expect(await build(code, FILE, HOST, { cache: false })).toBeNull();
  });
});

describe("the package's namespace is only read as namespace.name, so no lens leaves it unseen", () => {
  const NAMESPACE = "a namespace import of the package is only read as namespace.name";
  const cases: readonly Case[] = [
    [
      "lens read by a computed name, and called in another statement",
      `import * as s from "${PACKAGE}";
const make = s["lens"];
export const Split = make({ read(): s.uint256 { return 3n; } });
`,
      's["lens"]',
    ],
    [
      "lens read by a computed name, and called in place",
      `import * as s from "${PACKAGE}";
export const Computed = s["lens"]({ read(): s.uint256 { return 3n; } });
`,
      's["lens"]',
    ],
    [
      "a name read by a name that is computed",
      `import * as s from "${PACKAGE}";
const name = "lens";
export const made = s[name];
`,
      "s[name]",
    ],
    [
      "lens taken out by destructuring",
      `import * as s from "${PACKAGE}";
const { lens: make } = s;
export const Lens = make({ read(): s.uint256 { return 3n; } });
`,
      "s;",
    ],
    [
      "the namespace under another name",
      `import * as s from "${PACKAGE}";
const dsl = s;
export const Lens = dsl.lens({ read(): s.uint256 { return 3n; } });
`,
      "s;",
    ],
    [
      "the namespace passed to a function",
      `import * as s from "${PACKAGE}";
export const names = Object.keys(s);
`,
      "s);",
    ],
    [
      "the namespace exported",
      `import * as s from "${PACKAGE}";
export { s };
`,
      "s };",
    ],
    [
      "the namespace as the element of a tag",
      `import * as s from "${PACKAGE}";
export const element = <s.lens />;
`,
      "s.lens />",
      "lens.tsx",
    ],
  ];
  for (const [name, code, at, file = "lens.ts"] of cases)
    it(`refuses ${name}`, async () => {
      await expectRejection({ [file]: code }, { message: NAMESPACE, ...positionIn(code, at), source: "transform" });
      expect(() => transformSync(code, path.join(path.dirname(FILE), file), HOST, { cache: false })).toThrow(LensError);
    });
});

describe("what only shares the name is left as it is", () => {
  it("builds the lens beside a property, a key and a type named lens", async () => {
    const code = `import { lens, uint256 } from "${PACKAGE}";
import * as sol from "${PACKAGE}";
export type { lens as Lens } from "${PACKAGE}";
interface Options { lens: string; sol: typeof sol; made: (typeof sol)["lens"] }
type Factory = typeof lens;
const options = { lens: "by key", nested: { lens: () => "a method" } };
export const viaProperty = options.nested.lens();
export const viaOther = sol.pure;
export function annotated(make: Factory, given: Options): string {
  return given.lens;
}
export const Real = lens({ f(): uint256 { return 1n; } });
`;
    const built = await build(code, FILE, HOST, { cache: false });
    expect(built?.lenses.map((lens) => lens.resolved.name)).toEqual(["Real"]);
  });
});

describe("a declaration of the same name that a compiler erases does not hide the package's lens", () => {
  const lensesOf = async (code: string, file = FILE) =>
    (await build(code, file, HOST, { cache: false }))?.lenses.map((lens) => lens.resolved.name) ?? null;
  const BODY = "({ run(): uint256 { return 29n; } })";

  it.each([
    [
      "a type alias named like lens",
      `import { lens as make, uint256 } from "${PACKAGE}";
type make = typeof make;
export const Lens = make${BODY};
`,
    ],
    [
      "an interface named like lens",
      `import { lens as make, uint256 } from "${PACKAGE}";
interface make { tag: string }
export const Lens = make${BODY};
`,
    ],
    [
      "a namespace declared for its types, named like lens",
      `import { lens as make, uint256 } from "${PACKAGE}";
declare namespace make { type Tag = string }
export const Lens = make${BODY};
`,
    ],
    [
      "a type alias named like the namespace lens is read off",
      `import * as dsl from "${PACKAGE}";
import { uint256 } from "${PACKAGE}";
type dsl = typeof dsl;
export const Lens = dsl.lens({ run(): uint256 { return 29n; } });
`,
    ],
  ])("finds the lens beside %s, in the module and in the JavaScript a compiler makes of it", async (_what, code) => {
    expect(find(parseModule(FILE, code)).map((site) => site.name)).toEqual(["Lens"]);
    expect(await lensesOf(code)).toEqual(["Lens"]);
    // The JavaScript has no annotation left to read the method's signature from, so its lens is found and
    // then refused for that, never passed over.
    const { lens } = emitJavaScript({ lens: code });
    const emitted = FILE.replace(/\.ts$/, ".js");
    expect(find(parseModule(emitted, lens)).map((site) => site.name)).toEqual(["Lens"]);
    await expect(lensesOf(lens, emitted)).rejects.toThrow('the method "run" has no return type annotation');
  });

  // A namespace is a value when it holds one, and a compiler erases it when it holds only types. Which
  // of the two a use names is not read off the tree, so the use is refused rather than passed over.
  it.each([
    [
      "lens",
      `import { lens as make, uint256 } from "${PACKAGE}";
namespace make { export type Tag = string }
export const Lens = make${BODY};
`,
      "make({",
    ],
    [
      "the namespace lens is read off",
      `import * as dsl from "${PACKAGE}";
namespace dsl { export type Tag = string }
export const Lens = dsl.lens({ run(): dsl.uint256 { return 29n; } });
`,
      "dsl.lens({",
    ],
  ])("refuses a use of %s under a name a namespace of the module declares again", async (_what, code, at) => {
    await expectRejection(code, {
      message: "is imported from the package and declared again in this module",
      ...positionIn(code, at),
      source: "transform",
    });
    expect(() => transformSync(code, FILE, HOST, { cache: false })).toThrow(LensError);
  });
});

describe("the package is the package however a module spells its specifier", () => {
  const lens = (specifier: string) => `import { lens, uint256 } from "${specifier}";
export const Lens = lens({ run(): uint256 { return 17n; } });
`;
  const escaped = (character: string) => `\\u${character.charCodeAt(0).toString(16).padStart(4, "0")}`;

  it.each([
    ["a Unicode escape", "@morpho-org/viem-dlc/solidi\\u0074y"],
    ["a Unicode escape in capitals", "@morpho-org/viem-dlc/s\\u006Flidity"],
    ["a code point escape", "\\u{000040}morpho-org/viem-dlc/solidity"],
    ["a hexadecimal escape", "@morpho-org/viem-dlc/\\x73olidity"],
    ["a character escaped as itself", "@morpho-org\\/viem-dlc/solidity"],
    ["a line continuation", "@morpho-org/viem-dlc/sol\\\nidity"],
    ["every character escaped", [...PACKAGE].map(escaped).join("")],
  ])("finds the lens of a module that imports it with %s", async (_what, specifier) => {
    const code = lens(specifier);
    // The text does not hold the specifier, and the string it holds is the specifier.
    expect(code).not.toContain(PACKAGE);
    const [plain] = (await build(lens(PACKAGE), FILE, HOST, { cache: false }))?.lenses ?? [];
    const built = await build(code, FILE, HOST, { cache: false });
    expect(built?.lenses.map((found) => found.resolved.name)).toEqual(["Lens"]);
    expect(built?.lenses[0]?.artifact.bytecode).toBe(plain?.artifact.bytecode);
    expect(transformSync(code, FILE, HOST, { cache: false })?.code).toContain(
      `"bytecode":"${plain?.artifact.bytecode}"`,
    );
  });

  it("refuses a use of lens that is not a lens the same way", async () => {
    const code = `export { lens } from "@morpho-org/viem-dlc/solidi\\u0074y";\n`;
    await expectRejection(code, { message: SHAPE, ...positionIn(code, "lens }"), source: "transform" });
  });

  it("leaves a module that names another package alone", async () => {
    const code = lens("@morpho-org/viem-dlc/solidi\\u0074ies");
    expect(await build(code, FILE, HOST, { cache: false })).toBeNull();
  });
});

describe("the package is loaded by an import declaration, and in no way that hides its lens", () => {
  const LOADED = "loads the package when the module runs";
  const BODY = "({ run(): uint256 { return 17n; } })";
  const cases: readonly Case[] = [
    [
      "a dynamic import",
      `const { lens, uint256 } = await import("${PACKAGE}");
export const Lens = lens${BODY};
`,
      'import("',
    ],
    [
      "a dynamic import whose specifier is a template",
      `const { lens, uint256 } = await import(\`${PACKAGE}\`);
export const Lens = lens${BODY};
`,
      "import(`",
    ],
    [
      "a dynamic import whose specifier is spelled with an escape",
      `const { lens, uint256 } = await import("@morpho-org/viem-dlc/solidi\\u0074y");
export const Lens = lens${BODY};
`,
      'import("',
    ],
    [
      "a dynamic import that nothing is taken from",
      `export const loading = import("${PACKAGE}");
`,
      'import("',
    ],
    [
      "a require",
      `const { lens, uint256 } = require("${PACKAGE}");
export const Lens = lens${BODY};
`,
      'require("',
    ],
    [
      "an import that is assigned a require",
      `import dsl = require("${PACKAGE}");
export const Lens = dsl.lens({ run(): dsl.uint256 { return 17n; } });
`,
      'require("',
    ],
  ];
  for (const [name, code, at] of cases)
    it(`refuses ${name}`, async () => {
      await expectRejection(code, { message: LOADED, ...positionIn(code, at), source: "transform" });
      expect(() => transformSync(code, FILE, HOST, { cache: false })).toThrow(LensError);
    });

  it("leaves another module loaded that way, and the package named as a type, as they are", async () => {
    const code = `import { lens, uint256 } from "${PACKAGE}";
type Dsl = typeof import("${PACKAGE}");
export const other = import("./other.js");
export const named = (name: string) => import(name);
export const joined = import(\`${PACKAGE}/\${"yul"}\`);
export const required = [require("node:fs"), require(), (0, eval)("require")("${PACKAGE}")];
export const made = (make: Dsl["lens"]) => make;
export const Lens = lens${BODY};
`;
    const built = await build(code, FILE, HOST, { cache: false });
    expect(built?.lenses.map((lens) => lens.resolved.name)).toEqual(["Lens"]);
  });
});
