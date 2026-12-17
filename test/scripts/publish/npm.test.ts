import { spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

import { afterAll, describe, expect, it } from "vitest";

describe("npm.ts", () => {
  const dir = mkdtempSync(join(tmpdir(), "viem-dlc-npm-wrapper-"));
  afterAll(() => rmSync(dir, { recursive: true }));
  const script = fileURLToPath(new URL("../../../scripts/publish/npm.ts", import.meta.url));

  // Runs the wrapper with a PATH whose npm is the given npm-cli.js, as Node's bin/npm links to it.
  function run(name: string, cli: string, args: readonly string[]) {
    const bin = join(dir, name, "bin");
    mkdirSync(bin, { recursive: true });
    const target = join(dir, name, "npm-cli.js");
    writeFileSync(target, cli);
    chmodSync(target, 0o755);
    symlinkSync(target, join(bin, "npm"));
    return spawnSync(process.execPath, [script, ...args], {
      encoding: "utf8",
      env: { ...process.env, PATH: bin },
      stdio: ["ignore", "pipe", "pipe"],
      timeout: 60_000,
      killSignal: "SIGKILL",
    });
  }

  it("passes its arguments to a single-threaded npm and relays its output", () => {
    const result = run(
      "echo",
      'console.log(JSON.stringify({ execArgv: process.execArgv, args: process.argv.slice(2) }));\nconsole.error("npm notice");\n',
      ["publish", "/tmp/package.tgz", "--ignore-scripts", "--provenance", "--access", "public", "--tag", "latest"],
    );
    expect(result.status).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({
      execArgv: ["--single-threaded"],
      args: [
        "publish",
        "/tmp/package.tgz",
        "--ignore-scripts",
        "--provenance",
        "--access",
        "public",
        "--tag",
        "latest",
      ],
    });
    expect(result.stderr).toBe("npm notice\n");
  });

  it("exits with npm's status", () => {
    const result = run("failing", 'console.error("npm error code E403");\nprocess.exitCode = 3;\n', ["publish"]);
    expect(result.status).toBe(3);
    expect(result.stderr).toBe("npm error code E403\n");
  });
});
