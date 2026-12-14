/** The lint rules under ESLint's RuleTester, TypeScript stripped to the JavaScript ESLint's default parser reads. */
import fs from "node:fs";
import { stripTypeScriptTypes } from "node:module";

import { RuleTester } from "eslint";
import { expect, it } from "vitest";

import plugin from "../../src/lint/index.js";

/** TypeScript as Node strips it: types become spaces, so every position stays. */
const ts = (code: string) => stripTypeScriptTypes(code);

const tester = new RuleTester({
  languageOptions: { ecmaVersion: "latest", sourceType: "module", parserOptions: { ecmaFeatures: { jsx: true } } },
});
// biome-ignore lint/suspicious/noExplicitAny: RuleTester's rule type is ESLint's own, which the plugin doesn't import.
const rule = (name: keyof typeof plugin.rules) => plugin.rules[name] as any;

const mutated = (name: string) => [{ messageId: "mutated", data: { name } }];
const IMPORT = 'import { abi } from "./abis.ts";\n';

tester.run("no-mutating-imports", rule("no-mutating-imports"), {
  valid: [
    `${IMPORT}const names = abi.map((item) => item.name); const copy = [...abi]; copy.push(names.length);`,
    `${IMPORT}function add(abi) { abi.push(1); abi[0].name = "x"; }`,
    `${IMPORT}{ const abi = []; abi.push(1); delete abi[0]; }`,
    `${IMPORT}try { run(); } catch (abi) { abi.message = "x"; }`,
    `${IMPORT}const add = (abi) => Object.assign(abi, { a: 1 });`,
    `${IMPORT}const local = {}; local.a = 1; Object.assign(local, { b: 2 }); local.list = []; local.list.push(1);`,
    // Reassigning the binding itself is no-import-assign's.
    `${IMPORT}abi = [];`,
    // Map and Set mutators aren't told from other methods named alike: not reported.
    'import { cache } from "./cache.ts";\ncache.set("a", 1); cache.add(2); cache.delete("a"); cache.clear();',
    `${IMPORT}const Object = { assign() {} }; Object.assign(abi, { a: 1 });`,
    ts(`${IMPORT}function sorted(abi: { name: string }[]) { return abi.sort(); }`),
    // A namespace's own function, not an array method.
    'import * as R from "ramda";\nR.sort((a, b) => a - b, [2, 1]); R.reverse([1, 2]);',
  ],
  invalid: [
    { code: `${IMPORT}abi[0].name = "x";`, errors: mutated("abi") },
    { code: 'import { counts } from "./counts.ts";\ncounts.total += 1;', errors: mutated("counts") },
    { code: 'import { x } from "./x.ts";\nx.a.b++;', errors: mutated("x") },
    { code: `${IMPORT}delete abi[0];`, errors: mutated("abi") },
    { code: 'import config from "./config.ts";\nObject.assign(config, { a: 1 });', errors: mutated("config") },
    {
      code: 'import config from "./config.ts";\nObject.defineProperty(config.inner, "a", { value: 1 });',
      errors: mutated("config"),
    },
    { code: 'import config from "./config.ts";\nObject.defineProperties(config, {});', errors: mutated("config") },
    { code: 'import config from "./config.ts";\nObject.setPrototypeOf(config, null);', errors: mutated("config") },
    ...["push", "pop", "shift", "unshift", "splice", "sort", "reverse", "fill", "copyWithin"].map((method) => ({
      code: `${IMPORT}abi.items.${method}();`,
      errors: mutated("abi"),
    })),
    { code: `${IMPORT}abi.push({ type: "function" });`, errors: mutated("abi") },
    { code: `${IMPORT}abi["push"]({ type: "function" });`, errors: mutated("abi") },
    { code: `${IMPORT}abi?.items.push(1);`, errors: mutated("abi") },
    { code: 'import * as ns from "./ns.ts";\nns.x.push(1);', errors: mutated("ns") },
    { code: 'import * as ns from "./ns.ts";\nns.x = 1;', errors: mutated("ns") },
    { code: 'import { abi as items } from "./abis.ts";\nitems.reverse();', errors: mutated("items") },
    { code: `${IMPORT}[abi.first] = [1];`, errors: mutated("abi") },
    { code: `${IMPORT}({ a: abi.second, ...abi.rest } = {});`, errors: [...mutated("abi"), ...mutated("abi")] },
    { code: `${IMPORT}for (abi.last of [1, 2]) {}`, errors: mutated("abi") },
    { code: `${IMPORT}export function extend() { abi.push(1); }`, errors: mutated("abi") },
    { code: ts(`${IMPORT}(abi as unknown[]).push({ extra: true });`), errors: mutated("abi") },
    { code: ts(`${IMPORT}abi!.length = 0;`), errors: mutated("abi") },
    {
      code: `${IMPORT}export const Page = () => { abi.push(1); return <div>{abi.length}</div>; };`,
      filename: "page.tsx",
      errors: mutated("abi"),
    },
  ],
});

const SOLIDITY = 'import { view } from "@morpho-org/viem-dlc/solidity";\n';
const LENS = 'view("answerOf(uint256 x) returns (uint256)").using({})`return x;`';
const bare = (source: string, lens = "answerOf") => ({ messageId: "bare", data: { source, lens } });

tester.run("no-side-effect-imports-with-lenses", rule("no-side-effect-imports-with-lenses"), {
  valid: [
    `import "server-only";\nimport "client-only";\n${SOLIDITY}export const answerOf = ${LENS};`,
    // No exported lens: a contract, a lens nothing exports, a view() in a function, another package's view.
    `import "./setup.ts";\nimport { contract } from "@morpho-org/viem-dlc/solidity";\nexport const IVault = contract("./IVault.sol");`,
    `import "./setup.ts";\n${SOLIDITY}const answerOf = ${LENS};\nexport const used = answerOf;`,
    `import "./setup.ts";\n${SOLIDITY}export function make() { return ${LENS}; }`,
    `import "./setup.ts";\nimport { view } from "./other.ts";\nexport const answerOf = ${LENS};`,
    {
      code: `import "./polyfill.ts";\n${SOLIDITY}export const answerOf = ${LENS};`,
      options: [{ allow: ["./polyfill.ts"] }],
    },
  ],
  invalid: [
    { code: `import "./setup.ts";\n${SOLIDITY}export const answerOf = ${LENS};`, errors: [bare("./setup.ts")] },
    {
      code: `import "./a.ts";\nimport "./b.ts";\nimport {} from "./c.ts";\n${SOLIDITY}export const answerOf = ${LENS};`,
      errors: [bare("./a.ts"), bare("./b.ts"), bare("./c.ts")],
    },
    {
      code: `import "./setup.ts";\nimport { view as lens } from "@morpho-org/viem-dlc/solidity";\nexport const answerOf = ${LENS.replace("view", "lens")};`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./setup.ts";\nimport * as sol from "@morpho-org/viem-dlc/solidity";\nexport const answerOf = sol.${LENS};`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./setup.ts";\n${SOLIDITY}const answer = ${LENS};\nexport { answer as answerOf };`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./setup.ts";\n${SOLIDITY}const answer = ${LENS};\nexport const answerOf = answer.rename({});`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./setup.ts";\nimport { scoped as inScope } from "@morpho-org/viem-dlc/solidity";\nconst view = inScope("@acme/pkg");\nexport const answerOf = ${LENS};`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./setup.ts";\nimport * as sol from "@morpho-org/viem-dlc/solidity";\nconst lens = sol.scoped("@acme/pkg");\nexport const answerOf = ${LENS.replace("view", "lens")};`,
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "server-only";\n${SOLIDITY}export const answerOf = ${LENS};`,
      options: [{ allow: ["./polyfill.ts"] }],
      errors: [bare("server-only")],
    },
    {
      code: ts(`import "./setup.ts";\n${SOLIDITY}export const answerOf = ${LENS} as unknown as Function;`),
      errors: [bare("./setup.ts")],
    },
    {
      code: `import "./styles.css";\n${SOLIDITY}export const answerOf = ${LENS};\nexport default function Page() { return <div />; }`,
      filename: "page.tsx",
      errors: [bare("./styles.css")],
    },
  ],
});

it("names itself and its version as the package does, and enables both rules in its recommended config", () => {
  const { version } = JSON.parse(fs.readFileSync(new URL("../../package.json", import.meta.url), "utf8"));
  expect(plugin.meta).toEqual({ name: "viem-dlc", version });
  expect(plugin.configs.recommended).toEqual({
    plugins: { "viem-dlc": plugin },
    rules: {
      "viem-dlc/no-mutating-imports": "error",
      "viem-dlc/no-side-effect-imports-with-lenses": "error",
    },
  });
});
