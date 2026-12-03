/**
 * The plugin in tsdown, which builds with Rolldown: a library build, and watch mode.
 * Runs the built package: `pnpm test` builds first.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { describe, expect, it } from "vitest";

import { requireAnvil, startAnvil } from "../helpers/anvil.js";

import { describeHost, LENS_SOURCE } from "./helpers/host-suite.js";
import { bin, installPackage, Project, ROOT } from "./helpers/project.js";
import { expectNoLensSourceInMaps } from "./helpers/source-maps.js";

describeHost({
  name: "tsdown",
  template: "app",
  run: (project) => project.run([bin("tsdown")]),
  served: (project) => project.bytecodeUnder("dist"),
  step: (project) => project.stepUnder("dist"),
  output: { directories: ["dist"] },
  async watch(project) {
    const watcher = project.start([bin("tsdown"), "--watch"]);
    return { served: () => project.bytecodeUnder("dist"), output: watcher.output, stop: watcher.stop };
  },
});

describe("a tsdown bundle, beyond the shared suite", { timeout: 120_000 }, () => {
  it("with a source map, the map holds no lens body", async () => {
    const project = new Project("app");
    try {
      const built = await project.run([bin("tsdown"), "--sourcemap"]);
      expect(built.ok, built.output).toBe(true);
      expect(project.bytecodeUnder("dist", ["dist/index.mjs.map"])).toBe((await project.expectedLens()).bytecode);
      // The runtime entry reads lenses with viem's call, which viem splits in two chunks of its own. Each
      // is named with a hash of what it holds.
      const found = expectNoLensSourceInMaps(project, "dist");
      const unhashed = (files: readonly string[]) => files.map((file) => file.replace(/-[\w-]{8}\.mjs/, "-*.mjs"));
      expect({ ...found, external: unhashed(found.external), linked: unhashed(found.linked) }).toEqual({
        external: ["dist/call-*.mjs.map", "dist/ccip-*.mjs.map", "dist/index.mjs.map"],
        inline: [],
        linked: ["dist/call-*.mjs", "dist/ccip-*.mjs", "dist/index.mjs"],
      });
    } finally {
      project.remove();
    }
  });

  it("runs where nothing is installed: no compiler, no parser, no package", async () => {
    const project = new Project("app");
    // Outside the repository, so nothing is found by walking up.
    const elsewhere = fs.mkdtempSync(path.join(os.tmpdir(), "viem-dlc-bundle-"));
    try {
      const built = await project.run([bin("tsdown")]);
      expect(built.ok, built.output).toBe(true);
      fs.cpSync(project.file("dist"), elsewhere, { recursive: true });
      const run = spawnSync(
        process.execPath,
        [
          "--input-type=module",
          "--eval",
          'const { QuoteLens } = await import("./index.mjs"); console.log(JSON.stringify({ bytecode: QuoteLens.bytecode, call: Object.keys(QuoteLens.with()) }));',
        ],
        { cwd: elsewhere, encoding: "utf8" },
      );
      expect(run.status, run.stderr).toBe(0);
      expect(JSON.parse(run.stdout)).toEqual({
        bytecode: (await project.expectedLens()).bytecode,
        call: ["abi", "address", "factory", "factoryData"],
      });
    } finally {
      project.remove();
      fs.rmSync(elsewhere, { recursive: true, force: true });
    }
  });

  // A library publishes its lenses compiled. Whoever installs it needs no integration and no compiler:
  // an integration does not transform a dependency.
  it.skipIf(!requireAnvil())(
    "a library packed after the build is read by a consumer with no integration, no compiler and no parser",
    async () => {
      const project = new Project("app");
      const packed = fs.mkdtempSync(path.join(os.tmpdir(), "viem-dlc-library-"));
      // Outside the repository, so nothing is found by walking up.
      const consumer = fs.mkdtempSync(path.join(os.tmpdir(), "viem-dlc-library-consumer-"));
      const evm = await startAnvil();
      try {
        project.write(
          "package.json",
          `${JSON.stringify(
            {
              name: "fixture-lens-library",
              version: "1.0.0",
              type: "module",
              exports: { ".": "./dist/index.mjs" },
              files: ["dist"],
              dependencies: { "@morpho-org/viem-dlc": "*" },
            },
            null,
            2,
          )}\n`,
        );
        const built = await project.run([bin("tsdown")]);
        expect(built.ok, built.output).toBe(true);
        execFileSync("pnpm", ["pack", "--config.ignore-scripts=true", "--pack-destination", packed], {
          cwd: project.dir,
          stdio: "pipe",
        });
        const [tarball] = fs.readdirSync(packed);
        expect(tarball).toBeDefined();

        // The consumer installs the library and what it depends on: this package without its optional peers.
        installPackage(consumer);
        for (const name of ["viem", "valibot"])
          fs.symlinkSync(
            fs.realpathSync(path.join(ROOT, "node_modules", name)),
            path.join(consumer, "node_modules", name),
          );
        const library = path.join(consumer, "node_modules/fixture-lens-library");
        fs.mkdirSync(library);
        execFileSync("tar", ["-xzf", path.join(packed, tarball as string), "-C", library, "--strip-components=1"]);
        fs.writeFileSync(
          path.join(consumer, "package.json"),
          '{ "name": "consumer", "private": true, "type": "module" }\n',
        );

        // What was published is the compiled lens, importing the runtime entry by name, and no lens source.
        const published = fs.readFileSync(path.join(library, "dist/index.mjs"), "utf8");
        expect(fs.readdirSync(library).sort()).toEqual(["dist", "package.json"]);
        expect(published).toContain('from "@morpho-org/viem-dlc/solidity"');
        expect(published).toMatch(/compiledLens\(\{/);
        expect(published).not.toMatch(LENS_SOURCE);
        expect(published).not.toContain(".implementation(");

        fs.writeFileSync(
          path.join(consumer, "read.mjs"),
          `import { createRequire } from "node:module";

import { QuoteLens } from "fixture-lens-library";
import { createPublicClient, http } from "viem";

const require = createRequire(import.meta.url);
const installed = ["solc", "oxc-parser", "oxc-resolver", "@typescript-eslint/scope-manager"].filter((name) => {
  try {
    require.resolve(name);
    return true;
  } catch {
    return false;
  }
});
const client = createPublicClient({ transport: http(process.env.RPC_URL) });
const quote = await client.readContract({ ...QuoteLens.with(), functionName: "quote", args: [1000n, 2n * 10n ** 18n, 10n ** 16n] });
console.log(JSON.stringify({ installed, gross: String(quote.gross), fee: String(quote.fee), net: String(quote.net) }));
`,
        );
        const read = spawnSync(process.execPath, ["read.mjs"], {
          cwd: consumer,
          encoding: "utf8",
          env: { PATH: process.env.PATH, RPC_URL: (evm.client.transport as unknown as { url: string }).url },
        });
        expect(read.status, read.stderr).toBe(0);
        expect(JSON.parse(read.stdout)).toEqual({ installed: [], gross: "2000", fee: "20", net: "1980" });
      } finally {
        evm.stop();
        project.remove();
        fs.rmSync(packed, { recursive: true, force: true });
        fs.rmSync(consumer, { recursive: true, force: true });
      }
    },
  );
});
