/** The built plugin in oxlint's jsPlugins: both rules fire on a .tsx module, as the oxlint CLI runs them. */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

import { expect, it } from "vitest";

const REPOSITORY = path.resolve(import.meta.dirname, "../..");
const OXLINT = path.join(REPOSITORY, "node_modules/.bin/oxlint");
const PLUGIN = path.join(REPOSITORY, "dist/lint/index.js");
const hasOxlint = fs.existsSync(OXLINT);

const title = hasOxlint
  ? "reports both rules through oxlint's jsPlugins"
  : "reports both rules through oxlint's jsPlugins (skipped: node_modules/.bin/oxlint isn't installed)";

it.skipIf(!hasOxlint)(title, () => {
  const dir = path.join(REPOSITORY, "test/lint/.generated/oxlint");
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(
    path.join(dir, ".oxlintrc.json"),
    JSON.stringify({
      jsPlugins: [PLUGIN],
      rules: { "viem-dlc/no-mutating-imports": "error", "viem-dlc/no-side-effect-imports-with-lenses": "error" },
    }),
  );
  fs.writeFileSync(
    path.join(dir, "page.tsx"),
    `import "./setup.ts";
import { view as lens } from "@morpho-org/viem-dlc/solidity";
import { abi } from "./abis.ts";

export const answerOf = lens("answerOf(uint256 x) returns (uint256)").using({})\`return x;\`;

(abi as unknown[]).push({ extra: true });

export function local(abi: unknown[]) {
  abi.push(1);
}

export default function Page(props: { n: number }) {
  return <div>{props.n}</div>;
}
`,
  );

  let output = "";
  try {
    execFileSync(OXLINT, ["-c", ".oxlintrc.json", "--format", "json", "page.tsx"], {
      cwd: dir,
      encoding: "utf8",
      stdio: "pipe",
    });
  } catch (error) {
    output = (error as { stdout: string }).stdout;
  }
  const reports = (
    JSON.parse(output) as { diagnostics: { code: string; labels: { span: { line: number } }[] }[] }
  ).diagnostics
    .filter(({ code }) => code.startsWith("viem-dlc"))
    .map(({ code, labels }) => [code, labels[0]?.span.line]);

  expect(reports).toEqual([
    ["viem-dlc(no-side-effect-imports-with-lenses)", 1],
    ["viem-dlc(no-mutating-imports)", 7],
  ]);
});
