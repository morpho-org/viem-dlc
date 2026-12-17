import {
  chmodSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";

import { afterAll, afterEach, describe, expect, it, vi } from "vitest";

import { npmCommand, runNpm, runStep, setOutputs } from "../../../scripts/publish/workflow.ts";

describe("setOutputs", () => {
  const dirs: string[] = [];
  afterEach(() => {
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true });
  });

  function outputFile(): string {
    const dir = mkdtempSync(join(tmpdir(), "viem-dlc-outputs-"));
    dirs.push(dir);
    return join(dir, "output");
  }

  it("appends one key=value line per output", () => {
    const file = outputFile();
    setOutputs(file, { tag: "v0.0.20" });
    setOutputs(file, { exists: "false", dist_tag: "latest" });
    expect(readFileSync(file, "utf8")).toBe("tag=v0.0.20\nexists=false\ndist_tag=latest\n");
  });

  it("refuses a value that spans lines, which could set another output", () => {
    expect(() => setOutputs(outputFile(), { tag: "v0.0.20\ndist_tag=latest" })).toThrow("output tag spans lines");
  });
});

describe("runStep", () => {
  afterEach(() => {
    process.exitCode = undefined;
    vi.restoreAllMocks();
  });

  it("reports a thrown error as an annotation and fails the step", () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => {});
    runStep(() => {
      throw new Error("refusing to publish it");
    });
    expect(log).toHaveBeenCalledWith("::error::refusing to publish it");
    expect(process.exitCode).toBe(1);
  });

  it("reports a rejected asynchronous step the same way", async () => {
    const log = vi.spyOn(console, "log").mockImplementation(() => {});
    await runStep(async () => {
      throw new Error("the tarball's publishConfig sets proxy");
    });
    expect(log).toHaveBeenCalledWith("::error::the tarball's publishConfig sets proxy");
    expect(process.exitCode).toBe(1);
  });

  it("leaves a passing step alone", () => {
    runStep(() => {});
    expect(process.exitCode).toBeUndefined();
  });
});

describe("npmCommand and runNpm", () => {
  const dir = mkdtempSync(join(tmpdir(), "viem-dlc-npm-"));
  afterAll(() => rmSync(dir, { recursive: true }));

  // A PATH directory whose `npm` links to `cli`, as Node's bin/npm links to npm-cli.js.
  function pathTo(name: string, cli: string, source: string): string {
    const bin = join(dir, name, "bin");
    mkdirSync(bin, { recursive: true });
    const target = join(dir, name, cli);
    writeFileSync(target, source);
    chmodSync(target, 0o755);
    symlinkSync(target, join(bin, "npm"));
    return bin;
  }

  it("runs a JavaScript npm under this Node with --single-threaded", () => {
    const bin = pathTo("js", "npm-cli.js", "");
    expect(npmCommand(["", join(dir, "absent"), bin].join(delimiter))).toEqual({
      command: process.execPath,
      prefix: ["--single-threaded", realpathSync(join(dir, "js", "npm-cli.js"))],
    });
  });

  it("starts any other npm by its path", () => {
    const bin = pathTo("sh", "npm.sh", "#!/bin/sh\n");
    expect(npmCommand(bin)).toEqual({ command: join(bin, "npm"), prefix: [] });
  });

  it("falls back to npm by name when PATH has none", () => {
    expect(npmCommand(join(dir, "absent"))).toEqual({ command: "npm", prefix: [] });
  });

  it("passes npm's arguments after the Node flag, with stdin closed", () => {
    const bin = pathTo(
      "echo",
      "npm-cli.cjs",
      'const { fstatSync } = require("node:fs");\n' +
        "console.log(JSON.stringify({ execArgv: process.execArgv, args: process.argv.slice(2), stdinIsNull: fstatSync(0).isCharacterDevice() }));\n",
    );
    const result = runNpm(["view", "x", "version"], { env: { ...process.env, PATH: bin } });
    expect(result.status).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({
      execArgv: ["--single-threaded"],
      args: ["view", "x", "version"],
      stdinIsNull: true,
    });
  });

  it("kills an npm that never exits, even one that ignores SIGTERM", () => {
    const bin = pathTo("stuck", "npm-cli.js", 'process.on("SIGTERM", () => {});\nsetInterval(() => {}, 1000);\n');
    const started = Date.now();
    const result = runNpm(["--version"], { env: { ...process.env, PATH: bin }, timeout: 500 });
    expect(result.status).toBeNull();
    expect(result.signal).toBe("SIGKILL");
    expect(Date.now() - started).toBeLessThan(10_000);
  });
});
