/**
 * The invariants every build integration has to hold, as one suite run against each host.
 *
 * A host is described by how to run it once, how to read the bytecode it then serves, and how to keep
 * it running in watch mode. The suite builds one fixture project and takes it through:
 *
 * - the first run: the lens compiles, the output holds no compiler, no parser and no lens source, no
 *   application module ran, and the working tree is as it was; the lens written with lens({ … }) is
 *   compiled from its module as written, so its return annotation is its ABI, and it executes;
 * - solc hidden: a warm cache builds, a cold one fails and names the lens;
 * - staleness: an edit to only a helper file, or to only `solidity.config.json`, changes the bytecode
 *   served, in a second cold run, in watch mode, and in watch mode started again after an edit it did
 *   not see; and a build that failed is repaired by an edit to only the file that failed it;
 * - every kind of solc diagnostic, at its TypeScript file, line and column.
 */
import { encodeFunctionData, type Hex } from "viem";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { type Evm, requireAnvil, startAnvil } from "../../helpers/anvil.js";

import { DIAGNOSTIC_CASES, expectedLine } from "./cases.js";
import { type BuiltFixtureLens, IGNORED, Project, type Run, type ServedStep, waitFor } from "./project.js";

export interface Watch {
  /** The bytecode the host serves now, or undefined while it has none to give. */
  served(): string | undefined | Promise<string | undefined>;
  output(): string;
  stop(): Promise<void>;
}

export interface Host {
  name: string;
  template: "app" | "next";
  /** One cold run: a new process on the project as it stands. */
  run(project: Project): Promise<Run>;
  /** What the host serves after that run: the lens's bytecode, unless `expected` says otherwise. */
  served(project: Project, run: Run): string | undefined;
  /** What `served` gives for a lens, when that is not its bytecode. */
  expected?(lens: BuiltFixtureLens): string;
  /** What the host serves, after that run, of the lens written with lens({ … }) in `src/step.ts`. */
  step(project: Project, run: Run): ServedStep | undefined;
  /** The directories holding the host's output, and the caches inside them, when it writes any. */
  output?: { directories: readonly string[]; caches?: readonly string[] };
  /** The host in watch mode, when it has one. */
  watch?(project: Project): Promise<Watch>;
  /** The host in watch mode for the test that starts on a failed build, when that takes another start. */
  watchAfterFailure?(project: Project): Promise<Watch>;
}

/** What must not reach production: the compiler, the parser, and the source of a lens. */
const COMPILER = /\bsolc\b|soljson/;
const PARSER = /oxc[-_]parser|oxc[-_]resolver|\bparseSync\b/;
export const LENS_SOURCE = /mulDivDown|lensHelperProduct|lensBodyQuote|lensStepNext/;

/** For a test and for the first run: a cold Next build among other test files takes a while. */
const TIMEOUT = 240_000;

const HELPER = "src/lib/math.ts";
const CONFIG = "solidity.config.json";
const STEP = "src/step.ts";

const NEXT = [{ type: "function", name: "next", stateMutability: "view", inputs: [{ type: "uint8" }], outputs: [] }];

export function describeHost(host: Host): void {
  describe(host.name, { timeout: TIMEOUT }, () => {
    let project: Project;
    let first: Run;
    let lens: BuiltFixtureLens;
    let evm: Evm | undefined;

    const expected = async () => {
      const built = await project.expectedLens();
      return { lens: built, served: host.expected ? host.expected(built) : built.bytecode };
    };
    /** Runs the host and expects it to serve the lens of the sources as they stand. */
    const runAndExpectCurrent = async (): Promise<string> => {
      const want = await expected();
      const run = await host.run(project);
      expect(run.ok, run.output).toBe(true);
      expect(host.served(project, run), run.output).toBe(want.served);
      return want.served;
    };

    beforeAll(async () => {
      project = new Project(host.template);
      lens = await project.expectedLens();
      first = await host.run(project);
      if (requireAnvil()) evm = await startAnvil();
    }, TIMEOUT);
    afterAll(() => {
      evm?.stop();
      project?.remove();
    });

    describe("the first run", () => {
      it("compiles the lens, its imports resolved through the host's alias", () => {
        expect(first.ok, first.output).toBe(true);
        expect(project.read("src/lens.ts")).toContain('from "@/lib/math"');
        expect(host.served(project, first), first.output).toBe(host.expected ? host.expected(lens) : lens.bytecode);
        expect(project.cachedLenses()).toHaveLength(2);
      });

      // A host that erased the module's types before the build read it would leave no signature to read.
      it("compiles the lens written with lens({ … }) from its module as written: the return annotation is its ABI", async () => {
        expect(project.read(STEP)).toContain("next(x: uint8): uint8 {");
        const served = host.step(project, first);
        expect(served?.returns, first.output).toBe("uint8");
        if (served?.bytecode !== undefined) expect(served.bytecode).toBe((await project.expectedLens(STEP)).bytecode);
      });

      it.skipIf(!requireAnvil())("serves a lens({ … }) that executes with Solidity's uint8", async () => {
        const bytecode = host.step(project, first)?.bytecode;
        // The check command serves no bytecode.
        if (bytecode === undefined) return;
        const deployed = await (evm as Evm).deploy(bytecode as Hex);
        const call = (x: number) =>
          (evm as Evm).call(deployed, encodeFunctionData({ abi: NEXT, functionName: "next", args: [x] }));
        expect(await call(254)).toEqual({ status: "success", data: `0x${"ff".padStart(64, "0")}` });
        expect((await call(255)).status).toBe("revert");
      });

      const { output } = host;
      if (output)
        it("writes output with no compiler, no parser and no lens source", () => {
          const search = (pattern: RegExp) => project.search(pattern, output.directories, output.caches);
          // The search finds what it looks for: the sources hold all three, and the output holds the lens.
          expect(project.search(LENS_SOURCE, ["src"])).not.toEqual([]);
          expect(project.search(COMPILER, ["node_modules/@morpho-org"])).not.toEqual([]);
          expect(project.search(PARSER, ["node_modules/@morpho-org"])).not.toEqual([]);
          expect(search(/0x60[0-9a-f]{64}/)).not.toEqual([]);
          expect(search(COMPILER)).toEqual([]);
          expect(search(PARSER)).toEqual([]);
          expect(search(LENS_SOURCE)).toEqual([]);
        });

      it("runs no application module", () => {
        expect(project.importLog()).toBe("");
      });

      it("leaves the working tree as it was, outside build output and the cache", () => {
        expect(project.changedFiles()).toEqual([]);
        expect(IGNORED).toEqual(expect.arrayContaining(project.ignoredEntries()));
      });
    });

    describe("with solc hidden", () => {
      afterAll(() => project.showSolc());

      it("a warm cache builds", async () => {
        project.hideSolc();
        await runAndExpectCurrent();
      });

      it("a cold cache fails the build, naming the lens", async () => {
        project.hideSolc();
        project.clean();
        expect(project.cachedLenses()).toEqual([]);
        const run = await host.run(project);
        expect(run.ok, run.output).toBe(false);
        // A host stops at the first of its two lens modules that fails, whichever it reaches first.
        expect(run.output).toMatch(
          /src\/(lens\.ts:\d+:\d+ - error: the lens QuoteLens|step\.ts:\d+:\d+ - error: the lens step) needs compiling: solc is not installed/,
        );
      });
    });

    describe("an edit changes the bytecode served", () => {
      it("in a second cold run, after editing only the return annotation of the lens({ … }) method", async () => {
        project.showSolc();
        project.edit(STEP, "import { lens, type uint8 }", "import { lens, type uint8, type uint16 }");
        project.edit(STEP, "next(x: uint8): uint8 {", "next(x: uint8): uint16 {");
        try {
          const run = await host.run(project);
          expect(run.ok, run.output).toBe(true);
          const served = host.step(project, run);
          expect(served?.returns, run.output).toBe("uint16");
          if (served?.bytecode !== undefined) expect(served.bytecode).toBe((await project.expectedLens(STEP)).bytecode);
        } finally {
          project.restore();
        }
      });

      it("in a second cold run, after editing only a helper file", async () => {
        const before = await runAndExpectCurrent();
        project.edit(HELPER, "return lensHelperProduct / d;", "return lensHelperProduct / d + 1n;");
        expect(await runAndExpectCurrent()).not.toBe(before);
      });

      it("in a second cold run, after editing only solidity.config.json", async () => {
        const before = await runAndExpectCurrent();
        project.edit(CONFIG, '"enabled": true', '"enabled": false');
        expect(await runAndExpectCurrent()).not.toBe(before);
      });

      const { watch: startWatch } = host;
      if (startWatch)
        it("in watch mode, after a helper edit, a solidity.config.json edit, and a helper edit made while stopped", async () => {
          project.restore();
          let watch = await startWatch(project);
          const serves = async (want: string, after: string) =>
            waitFor(
              async () => ((await watch.served()) === want ? want : undefined),
              `the host to serve the lens ${after}`,
              watch.output,
            );
          /** Makes one edit, checks it changes what must be served, and returns what that is. */
          const editAndExpect = async (file: string, from: string, to: string, before: string) => {
            project.edit(file, from, to);
            const after = (await expected()).served;
            expect(after).not.toBe(before);
            return after;
          };
          try {
            const initial = (await expected()).served;
            await serves(initial, "as first built");

            const afterHelper = await editAndExpect(HELPER, "/ d;", "/ d + 2n;", initial);
            await serves(afterHelper, "after the helper edit");

            const afterConfig = await editAndExpect(CONFIG, '"enabled": true', '"enabled": false', afterHelper);
            await serves(afterConfig, "after the configuration edit");

            // Whatever the host kept on disk while it ran must not outlive an edit it did not see.
            await watch.stop();
            const afterRestart = await editAndExpect(HELPER, "/ d + 2n;", "/ d + 3n;", afterConfig);
            watch = await startWatch(project);
            await serves(afterRestart, "after an edit made while it was stopped");
          } finally {
            await watch.stop();
          }
        });

      if (startWatch)
        it("in watch mode, a failed build is repaired by an edit to only the helper file, or to only solidity.config.json", async () => {
          project.restore();
          // The watcher starts on a build that solc refuses, after the helper and the configuration were read.
          project.edit(HELPER, "return lensHelperProduct / d;", "return lensHelperProduct / d == 0n;");
          const watch = await (host.watchAfterFailure ?? startWatch)(project);
          const reports = (message: string, when: string) =>
            waitFor(
              async () => {
                // A dev server builds, and so fails, when it is asked.
                await watch.served();
                return watch.output().includes(message) || undefined;
              },
              `the host to report the build that fails ${when}`,
              watch.output,
            );
          const serves = async (when: string) => {
            const want = (await expected()).served;
            await waitFor(
              async () => ((await watch.served()) === want ? want : undefined),
              `the host to serve the lens ${when}`,
              watch.output,
            );
          };
          try {
            await reports("Return argument type bool is not implicitly convertible", "on the helper");
            project.restore();
            await serves("after the helper alone was repaired");

            // A configuration that cannot be read at all, where the one before it could.
            const configuration = project.read(CONFIG);
            project.write(CONFIG, configuration.replace('"version": "0.8.36"', '"version": "latest"'));
            await reports("solidity.config.json must pin an exact compiler", "on the configuration");
            project.write(CONFIG, configuration);
            await serves("after the configuration alone was repaired");
          } finally {
            await watch.stop();
          }
        });
    });

    describe("reports what solc reports, at the TypeScript position", () => {
      for (const diagnosticCase of DIAGNOSTIC_CASES) {
        it(diagnosticCase.kind, async () => {
          project.restore();
          for (const [file, content] of Object.entries(diagnosticCase.files)) project.write(file, content);
          const run = await host.run(project);
          expect(run.ok, run.output).toBe(diagnosticCase.severity === "warning");
          const lines = [
            diagnosticCase,
            ...(diagnosticCase.alsoAt ?? []).map((at) => ({ ...diagnosticCase, ...at })),
          ].map((reported) => expectedLine(reported, project.read(reported.file)));
          expect(
            lines.filter((line) => run.output.includes(line)),
            run.output,
          ).not.toEqual([]);
        });
      }
    });

    it("after every run above: still no application module run, and no file touched but the ones edited here", () => {
      expect(project.importLog()).toBe("");
      expect(["src/lens.ts", STEP, HELPER, CONFIG]).toEqual(expect.arrayContaining(project.changedFiles()));
      expect(IGNORED).toEqual(expect.arrayContaining(project.ignoredEntries()));
    });
  });
}
