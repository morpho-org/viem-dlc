/**
 * The plugin in Vite: a production build, and the dev server as its watch mode.
 * Runs the built package: `pnpm test` builds first.
 */
import fs from "node:fs";

import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { type Evm, requireAnvil, startAnvil } from "../helpers/anvil.js";
import { positionIn } from "../helpers/harness.js";

import { describeHost, LENS_SOURCE } from "./helpers/host-suite.js";
import { bin, bytecodeIn, freePort, lastPrintedBytecode, Project, waitFor } from "./helpers/project.js";
import {
  expectHostResolution,
  REFUSED,
  REPORT,
  REPORTED_NAMES,
  type Reported,
  writeRefusedImport,
  writeResolutionFixture,
} from "./helpers/resolution.js";
import { expectNoLensSourceInMaps } from "./helpers/source-maps.js";

describeHost({
  name: "Vite",
  template: "app",
  run: (project) => project.run([bin("vite"), "build"]),
  served: (project) => project.bytecodeUnder("dist"),
  step: (project) => project.stepUnder("dist"),
  output: { directories: ["dist"] },
  async watch(project) {
    const port = await freePort();
    const server = project.start([bin("vite"), "--host", "127.0.0.1", "--port", String(port), "--strictPort"]);
    return {
      // The module as the dev server hands it to a browser.
      async served() {
        try {
          return bytecodeIn(await (await fetch(`http://127.0.0.1:${port}/src/lens.ts`)).text());
        } catch {
          return undefined;
        }
      },
      output: server.output,
      stop: server.stop,
    };
  },
});

describe("a Vite build, beyond the shared suite", { timeout: 120_000 }, () => {
  let project: Project;
  let evm: Evm | undefined;
  beforeAll(async () => {
    project = new Project("app");
    if (requireAnvil()) evm = await startAnvil();
  }, 60_000);
  afterAll(() => {
    evm?.stop();
    project?.remove();
  });

  describe("with source maps", () => {
    it.each([
      // Two scripts: the application's, and the chunk viem loads on demand from its call, which the runtime
      // entry reads lenses with.
      { sourcemap: "true", kind: "in files the scripts name", expected: { external: 2, inline: 0, linked: 2 } },
      { sourcemap: "inline", kind: "inline in the scripts", expected: { external: 0, inline: 2, linked: 0 } },
      { sourcemap: "hidden", kind: "in files no script names", expected: { external: 2, inline: 0, linked: 0 } },
    ])("$kind, no map holds a lens body", async ({ sourcemap, expected }) => {
      project.clean();
      const run = await project.run([bin("vite"), "build", "--sourcemap", sourcemap]);
      expect(run.ok, run.output).toBe(true);
      expect(project.bytecodeUnder("dist")).toBe((await project.expectedLens()).bytecode);
      const found = expectNoLensSourceInMaps(project, "dist");
      expect({ external: found.external.length, inline: found.inline.length, linked: found.linked.length }).toEqual(
        expected,
      );
    });

    /** A library build with source maps, of an entry that exports from the modules it is given. */
    const buildVersioned = (...modules: string[]) => {
      project.clean();
      project.write(
        "versioned/entry.ts",
        modules.map((module, index) => `export * as module${index} from "${module}";\n`).join(""),
      );
      project.write(
        "vite.versioned.config.ts",
        `import { fileURLToPath } from "node:url";

import { solidity } from "@morpho-org/viem-dlc/solidity/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [solidity()],
  resolve: { alias: { "@": fileURLToPath(new URL("./src", import.meta.url)) } },
  build: {
    minify: false,
    sourcemap: true,
    outDir: "dist/versioned",
    lib: { entry: "versioned/entry.ts", formats: ["es"], fileName: "entry" },
    rollupOptions: { external: ["viem", "@morpho-org/viem-dlc/solidity"] },
  },
});
`,
      );
      return project.run([bin("vite"), "build", "--config", "vite.versioned.config.ts"]);
    };
    /** What the build wrote that holds the source of a lens: a script, or a map with a module as written. */
    const writtenLensSource = (pattern: RegExp) =>
      fs.existsSync(project.file("dist/versioned")) ? project.search(pattern, ["dist/versioned"]) : [];

    // The source a map embeds for a module is what the module's loader returned. A module asked for with
    // a query or a fragment is another module of the same file, which Vite's own loader reads as written.
    it.each([
      { asked: "a query", suffix: "?revision=2" },
      { asked: "a fragment", suffix: "#second" },
      { asked: "a fragment that holds a slash", suffix: "#section/2" },
      { asked: "a fragment that ends like a source file", suffix: "#section/2.ts" },
      { asked: "a query and a fragment", suffix: "?revision=2#section/2" },
    ])("a lens module asked for with $asked stops the build at the lens, and no map is written", async ({ suffix }) => {
      project.restore();
      const run = await buildVersioned("../src/lens.ts", `../src/lens.ts${suffix}`);
      expect(run.ok, run.output).toBe(false);
      const { line, column } = positionIn(project.read("src/lens.ts"), 'contract("QuoteLens"');
      expect(run.output).toContain(
        `${project.file("src/lens.ts")}:${line}:${column} - error: the solidity plugin did not load`,
      );
      expect(writtenLensSource(LENS_SOURCE)).toEqual([]);
    });

    // The same pair of modules, asked for by path and with a fragment that holds a slash: no form of a
    // module's name leaves its lens unread. The lens that fits compiles or is refused, and the lens that
    // does not fit stops the build at its error.
    describe.each([
      { asked: "by its path alone", suffix: "" },
      { asked: "with a fragment that holds a slash", suffix: "#section/2" },
    ])("a module asked for $asked", ({ suffix }) => {
      const narrow = (value: string) => `import { contract, pure, uint8 } from "@morpho-org/viem-dlc/solidity";

export const NarrowLens = contract("NarrowLens", { read: pure().returns(uint8) }).implementation({ read: () => ${value} });
`;
      const BODY = /\.implementation\(/;

      it("whose lens compiles is built with no lens body, or stops the build at the lens", async () => {
        project.restore();
        project.write("src/narrow.ts", narrow("255n"));
        const run = await buildVersioned(`../src/narrow.ts${suffix}`);
        expect(writtenLensSource(BODY)).toEqual([]);
        if (suffix) {
          expect(run.ok, run.output).toBe(false);
          const { line, column } = positionIn(narrow("255n"), 'contract("NarrowLens"');
          expect(run.output).toContain(
            `${project.file("src/narrow.ts")}:${line}:${column} - error: the solidity plugin did not load`,
          );
        } else {
          expect(run.ok, run.output).toBe(true);
          expect(project.bytecodeUnder("dist/versioned")).toBe((await project.expectedLens("src/narrow.ts")).bytecode);
        }
      });

      it("whose lens does not compile stops the build at solc's error", async () => {
        project.restore();
        project.write("src/narrow.ts", narrow("256n"));
        const run = await buildVersioned(`../src/narrow.ts${suffix}`);
        expect(run.ok, run.output).toBe(false);
        const { line, column } = positionIn(narrow("256n"), "256n");
        expect(run.output).toContain(`${project.file("src/narrow.ts")}:${line}:${column} - error: `);
        expect(run.output).toContain("uint8");
        expect(writtenLensSource(BODY)).toEqual([]);
      });
    });

    // A # can also be a character of a directory's name, and is then no fragment.
    it("a lens module under a directory whose name holds a # is compiled, and no map holds its body", async () => {
      project.restore();
      const lens = project.read("src/lens.ts").replace('"./lib/constants"', '"../src/lib/constants"');
      project.write("part#1/lens.ts", lens);
      const run = await buildVersioned("../part#1/lens.ts");
      expect(run.ok, run.output).toBe(true);
      expect(project.bytecodeUnder("dist/versioned")).toBe((await project.expectedLens()).bytecode);
      expect(writtenLensSource(LENS_SOURCE)).toEqual([]);
    });
  });

  // No map is shipped from the dev server, which serves each module of a file as the plugin compiled it.
  it("the dev server compiles a lens module asked for with a query", async () => {
    project.restore();
    const port = await freePort();
    const server = project.start([bin("vite"), "--host", "127.0.0.1", "--port", String(port), "--strictPort"]);
    try {
      const served = await waitFor(
        async () => {
          try {
            return bytecodeIn(await (await fetch(`http://127.0.0.1:${port}/src/lens.ts?revision=2`)).text());
          } catch {
            return undefined;
          }
        },
        "the dev server to serve the lens",
        server.output,
      );
      expect(served).toBe((await project.expectedLens()).bytecode);
    } finally {
      await server.stop();
    }
  });

  // Each lens uses the nearest configuration above it, so one that appears nearer replaces the one in use.
  it("the dev server recompiles a lens when a nearer solidity.config.json is added, and when it is removed", async () => {
    project.restore();
    const port = await freePort();
    const server = project.start([bin("vite"), "--host", "127.0.0.1", "--port", String(port), "--strictPort"]);
    const serves = (want: string, when: string) =>
      waitFor(
        async () => {
          try {
            const served = bytecodeIn(await (await fetch(`http://127.0.0.1:${port}/src/lens.ts`)).text());
            return served === want ? want : undefined;
          } catch {
            return undefined;
          }
        },
        `the dev server to serve the lens ${when}`,
        server.output,
        30_000,
      );
    try {
      const outer = (await project.expectedLens()).bytecode;
      await serves(outer, "as first built");

      project.write("src/solidity.config.json", '{ "solc": { "version": "0.8.36" } }\n');
      const nearer = (await project.expectedLens()).bytecode;
      expect(nearer).not.toBe(outer);
      await serves(nearer, "after a nearer configuration was added");

      fs.rmSync(project.file("src/solidity.config.json"));
      await serves(outer, "after the nearer configuration was removed");
    } finally {
      await server.stop();
    }
  });

  // A test run ships no map either. Each module Vitest makes of the file holds the compiled lens.
  it("Vitest compiles a lens module asked for with a query or a fragment, a slash in it or not", async () => {
    project.restore();
    project.write(
      "src/versioned.spec.ts",
      `import { expect, it } from "vitest";

import { QuoteLens as plain } from "./lens";
import { QuoteLens as queried } from "./lens.ts?revision=2";
import { QuoteLens as fragment } from "./lens.ts#second";
import { QuoteLens as section } from "./lens.ts#section/2";

it("each module of the file holds the compiled lens", () => {
  expect([queried.bytecode, fragment.bytecode, section.bytecode]).toEqual([plain.bytecode, plain.bytecode, plain.bytecode]);
  console.log(JSON.stringify({ bytecode: section.bytecode }));
});
`,
    );
    const run = await project.run([bin("vitest"), "run", "src/versioned.spec.ts"]);
    expect(run.ok, run.output).toBe(true);
    expect(lastPrintedBytecode(run.output)).toBe((await project.expectedLens()).bytecode);
  });

  /** A library build of one entry, under a condition of the application's own. */
  const buildEntry = (entry: string) => {
    project.write(
      "vite.resolved.config.ts",
      `import { solidity } from "@morpho-org/viem-dlc/solidity/vite";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [solidity()],
  resolve: { conditions: ["fixture"] },
  build: {
    minify: false,
    outDir: "dist/resolved",
    lib: { entry: "${entry}", formats: ["es"], fileName: "entry" },
    rollupOptions: { external: ["viem", "@morpho-org/viem-dlc/solidity"] },
  },
});
`,
    );
    return project.run([bin("vite"), "build", "--config", "vite.resolved.config.ts"]);
  };

  // The plugin asks Vite's own resolver, and the build takes its answer for an import that names one
  // file whatever the conditions.
  it.skipIf(!requireAnvil())("a lens reads the module Vite bundles", async () => {
    project.restore();
    writeResolutionFixture(project, "resolved");
    project.write("resolved/entry.ts", `import { ${REPORTED_NAMES} } from "./lens";\n\nconsole.log(${REPORT});\n`);
    const built = await buildEntry("resolved/entry.ts");
    expect(built.ok, built.output).toBe(true);
    const run = await project.run(["dist/resolved/entry.js"]);
    expect(run.ok, run.output).toBe(true);
    await expectHostResolution(evm as Evm, JSON.parse(run.output) as Reported);
  });

  // What the application gets for an import with a query is what a loader makes of the file, here its
  // text. A lens that read the file as a module would return another value than the import gives.
  it.each([
    { asked: "a query", specifier: "./label.ts?raw" },
    { asked: "a fragment", specifier: "./label.ts#first" },
  ])("an import a lens reads through with $asked is refused at the import", async ({ specifier }) => {
    project.restore();
    const lens = `import { contract, pure, string } from "@morpho-org/viem-dlc/solidity";
import label from "${specifier}";

export { label };

export const LabelLens = contract("LabelLens", { label: pure().returns(string) }).implementation({
  label: () => label,
});
`;
    project.write("queried/lens.ts", lens);
    project.write("queried/label.ts", 'const label = "ready";\n\nexport default label;\n');
    project.write(
      "queried/entry.ts",
      'import { LabelLens, label } from "./lens";\n\nconsole.log(LabelLens.bytecode, label);\n',
    );
    const built = await buildEntry("queried/entry.ts");
    expect(built.ok, built.output).toBe(false);
    const { line, column } = positionIn(lens, `"${specifier}"`);
    expect(built.output).toContain(
      `${project.file("queried/lens.ts")}:${line}:${column} - error: "${specifier}" does not name a file alone`,
    );
  });

  it.each(REFUSED)("$name is refused at the import", async (refused) => {
    project.restore();
    const line = writeRefusedImport(project, "refused/lens.ts", refused);
    project.write(
      "refused/entry.ts",
      'import { RATE, RefusedLens } from "./lens";\n\nconsole.log(RefusedLens.bytecode, RATE);\n',
    );
    const built = await buildEntry("refused/entry.ts");
    expect(built.ok, built.output).toBe(false);
    expect(built.output).toContain(project.file(line));
  });
});
