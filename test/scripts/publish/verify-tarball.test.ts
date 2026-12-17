import { spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

import { afterAll, describe, expect, it } from "vitest";

import {
  loadBundledPacote,
  readTarballManifest,
  tarballFileName,
  verifyTarballIdentity,
  verifyTarballManifest,
  verifyTarballPath,
} from "../../../scripts/publish/verify-tarball.ts";
import { NPM_TIMEOUT_MS, runNpm } from "../../../scripts/publish/workflow.ts";

const declared = { name: "@morpho-org/viem-dlc", version: "0.0.20" };
const packed = [{ name: "@morpho-org/viem-dlc", version: "0.0.20", filename: "morpho-org-viem-dlc-0.0.20.tgz" }];

const dir = mkdtempSync(join(tmpdir(), "viem-dlc-tarball-"));
afterAll(() => rmSync(dir, { recursive: true }));

// Packing reads only the source directory, so npm stays off the network.
const offline = {
  ...process.env,
  npm_config_offline: "true",
  npm_config_update_notifier: "false",
  npm_config_audit: "false",
};

// Packs a real tarball with the npm on PATH, as the build job does.
function pack(name: string, manifest: object): string {
  const source = join(dir, name);
  mkdirSync(source);
  writeFileSync(join(source, "package.json"), JSON.stringify(manifest));
  writeFileSync(join(source, "index.js"), "export {};\n");
  const destination = join(dir, `${name}-out`);
  mkdirSync(destination);
  const result = runNpm(["pack", "--ignore-scripts", "--json", "--pack-destination", destination], {
    cwd: source,
    env: offline,
  });
  if (result.status !== 0) throw new Error(`npm pack failed (${result.signal ?? result.status}): ${result.stderr}`);
  const [{ filename }] = JSON.parse(result.stdout) as [{ filename: string }];
  return join(destination, filename);
}

// The pacote of the npm on PATH, as the publish job loads it.
function pacote() {
  const root = runNpm(["root", "--global"], { cwd: dir, env: offline });
  return loadBundledPacote(root.stdout.trim());
}

// A directory holding a package.json npm would accept for this release.
function packageDirectory(parent: string, name: string): string {
  const path = join(dir, parent, name);
  mkdirSync(path, { recursive: true });
  writeFileSync(join(path, "package.json"), JSON.stringify({ ...declared, publishConfig: { access: "public" } }));
  return path;
}

describe("tarballFileName", () => {
  it.each([
    [{ name: "@morpho-org/viem-dlc", version: "0.0.20" }, "morpho-org-viem-dlc-0.0.20.tgz"],
    [{ name: "viem-dlc", version: "1.2.3" }, "viem-dlc-1.2.3.tgz"],
  ])("names %j's tarball %s", (identity, name) => {
    expect(tarballFileName(identity)).toBe(name);
  });

  it("matches the file npm packs", { timeout: 60_000 }, () => {
    expect(basename(pack("named", declared))).toBe(tarballFileName(declared));
  });
});

describe("verifyTarballPath", () => {
  it("accepts the tarball npm packed for the planned version", { timeout: 60_000 }, () => {
    expect(() => verifyTarballPath(pack("accepted", declared), declared)).not.toThrow();
  });

  it("refuses a directory with the tarball's name", () => {
    expect(() => verifyTarballPath(packageDirectory("directory", tarballFileName(declared)), declared)).toThrow(
      "morpho-org-viem-dlc-0.0.20.tgz is not a regular file, such as a directory or a symlink",
    );
  });

  it("refuses a directory npm reads as this release under a name a build job could have reported", {
    timeout: 60_000,
  }, async () => {
    const path = packageDirectory("unpacked", "package");
    expect(await readTarballManifest(path, pacote())).toMatchObject(declared);
    expect(() => verifyTarballPath(path, declared)).toThrow("package is not morpho-org-viem-dlc-0.0.20.tgz");
  });

  it("refuses a symlink with the tarball's name, even to the real tarball", { timeout: 60_000 }, () => {
    const links = join(dir, "links");
    mkdirSync(links);
    const path = join(links, tarballFileName(declared));
    symlinkSync(pack("linked", declared), path);
    expect(() => verifyTarballPath(path, declared)).toThrow("is not a regular file");
  });

  it.each(["morpho-org-viem-dlc-0.0.21.tgz", "viem-dlc-0.0.20.tgz", "package.tgz"])(
    "refuses the real tarball under the name %s",
    { timeout: 60_000 },
    (name) => {
      const renamed = join(dir, `renamed-${name.replaceAll(".", "-")}`);
      mkdirSync(renamed);
      const path = join(renamed, name);
      copyFileSync(pack(`source-${name.replaceAll(".", "-")}`, declared), path);
      expect(() => verifyTarballPath(path, declared)).toThrow(`${name} is not morpho-org-viem-dlc-0.0.20.tgz`);
    },
  );

  it("refuses a missing tarball", () => {
    expect(() => verifyTarballPath(join(dir, "absent", tarballFileName(declared)), declared)).toThrow(
      "morpho-org-viem-dlc-0.0.20.tgz is missing",
    );
  });
});

// Runs the step as the publish job does: from a checkout, with the planned version in VERSION.
describe("verify-tarball.ts", () => {
  const script = fileURLToPath(new URL("../../../scripts/publish/verify-tarball.ts", import.meta.url));
  const checkout = join(dir, "checkout");
  mkdirSync(checkout);
  writeFileSync(join(checkout, "package.json"), JSON.stringify(declared));

  // Bounded like the npm commands the script runs, so a stuck child fails the test instead of
  // blocking the worker: a synchronous spawn can't be interrupted by the test's own timeout.
  function run(path: string) {
    return spawnSync(process.execPath, [script, path], {
      cwd: checkout,
      encoding: "utf8",
      env: { ...process.env, VERSION: declared.version },
      stdio: ["ignore", "pipe", "pipe"],
      timeout: 2 * NPM_TIMEOUT_MS,
      killSignal: "SIGKILL",
    });
  }

  it("verifies the packed tarball", { timeout: 60_000 }, () => {
    const result = run(pack("cli", { ...declared, publishConfig: { access: "public" } }));
    expect(result.stdout).toContain("verified @morpho-org/viem-dlc@0.0.20");
    expect(result.status).toBe(0);
  });

  it("refuses a directory in the tarball's place before npm reads it", () => {
    const result = run(packageDirectory("cli-directory", tarballFileName(declared)));
    expect(result.stdout).toContain("::error::morpho-org-viem-dlc-0.0.20.tgz is not a regular file");
    expect(result.status).toBe(1);
  });
});

describe("verifyTarballIdentity", () => {
  it("accepts the declared package at the planned version", () => {
    expect(() => verifyTarballIdentity(packed, declared, "0.0.20")).not.toThrow();
  });

  it("refuses a plan that differs from the checked-out package.json", () => {
    expect(() => verifyTarballIdentity(packed, declared, "0.0.21")).toThrow("but the build job planned 0.0.21");
  });

  it.each([
    ["another package", [{ ...packed[0], name: "viem-dlc" }], "holds viem-dlc@0.0.20"],
    ["another version", [{ ...packed[0], version: "0.0.19" }], "holds @morpho-org/viem-dlc@0.0.19"],
    ["no identity", [{}], "holds undefined@undefined"],
  ])("refuses a tarball holding %s", (_, description, message) => {
    expect(() => verifyTarballIdentity(description, declared, "0.0.20")).toThrow(message);
  });

  it.each([
    ["no tarball", []],
    ["two tarballs", [packed[0], packed[0]]],
    ["something else", { name: "@morpho-org/viem-dlc", version: "0.0.20" }],
  ])("refuses a description of %s", (_, description) => {
    expect(() => verifyTarballIdentity(description, declared, "0.0.20")).toThrow("exactly one tarball");
  });
});

describe("verifyTarballManifest", () => {
  it.each([
    ["no publishConfig", {}],
    ["public access", { access: "public" }],
    ["npm's registry", { registry: "https://registry.npmjs.org" }],
    ["npm's registry with a trailing slash", { access: "public", registry: "https://registry.npmjs.org/" }],
  ])("accepts %s", (_, publishConfig) => {
    expect(() => verifyTarballManifest({ ...declared, publishConfig }, declared)).not.toThrow();
  });

  it.each([
    ["proxy", "http://127.0.0.1:8080"],
    ["https-proxy", "http://127.0.0.1:8080"],
    ["ca", "-----BEGIN CERTIFICATE-----"],
    ["strict-ssl", false],
    ["tag", "latest"],
  ])("refuses a publishConfig that sets %s, even with the right name and version", (key, value) => {
    expect(() =>
      verifyTarballManifest({ ...declared, publishConfig: { access: "public", [key]: value } }, declared),
    ).toThrow(`publishConfig sets ${key} to ${JSON.stringify(value)}`);
  });

  it.each([
    "http://registry.npmjs.org",
    "https://registry.npmjs.org.example.com/",
    "https://registry.yarnpkg.com",
    "HTTPS://REGISTRY.NPMJS.ORG",
  ])("refuses registry %s", (registry) => {
    expect(() => verifyTarballManifest({ ...declared, publishConfig: { registry } }, declared)).toThrow(
      "publishConfig sets registry",
    );
  });

  it.each(["restricted", true])("refuses access %j", (access) => {
    expect(() => verifyTarballManifest({ ...declared, publishConfig: { access } }, declared)).toThrow(
      "publishConfig sets access",
    );
  });

  it.each([[["proxy"]], ["proxy"], [1]])("refuses a publishConfig of %j", (publishConfig) => {
    expect(() => verifyTarballManifest({ ...declared, publishConfig }, declared)).toThrow("not an object");
  });

  it.each([
    ["another package", { ...declared, name: "viem-dlc" }, "names viem-dlc@0.0.20"],
    ["another version", { ...declared, version: "0.0.19" }, "names @morpho-org/viem-dlc@0.0.19"],
  ])("refuses a package.json naming %s", (_, manifest, message) => {
    expect(() => verifyTarballManifest(manifest, declared)).toThrow(message);
  });
});

// Reads real tarballs through the pacote of the npm on PATH, as the publish job does.
describe("readTarballManifest", () => {
  it("reads a clean tarball's package.json as publishable", { timeout: 60_000 }, async () => {
    const tarball = pack("clean", { ...declared, publishConfig: { access: "public" } });
    const manifest = await readTarballManifest(tarball, pacote());
    expect(() => verifyTarballManifest(manifest, declared)).not.toThrow();
  });

  it("refuses a tarball whose name and version match but whose publishConfig sets a proxy", {
    timeout: 60_000,
  }, async () => {
    const tarball = pack("proxied", { ...declared, publishConfig: { access: "public", proxy: "http://127.0.0.1:9" } });
    const manifest = await readTarballManifest(tarball, pacote());
    expect(manifest).toMatchObject(declared);
    expect(() => verifyTarballManifest(manifest, declared)).toThrow('publishConfig sets proxy to "http://127.0.0.1:9"');
  });

  it("refuses an npm root without pacote", () => {
    expect(() => loadBundledPacote(dir)).toThrow();
  });
});
