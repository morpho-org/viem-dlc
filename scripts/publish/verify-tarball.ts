import { lstatSync, readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { basename, dirname, join, resolve } from "node:path";

import { requireEnv, runNpm, runStep } from "./workflow.ts";

/** A package's name and version. */
export interface PackageIdentity {
  readonly name: string;
  readonly version: string;
}

/** The fields of a tarball's package.json, as `npm publish` reads it, that the publish job checks. */
export interface TarballManifest {
  readonly name?: unknown;
  readonly version?: unknown;
  readonly publishConfig?: unknown;
}

/** The part of pacote through which `npm publish` reads a tarball's package.json. */
export interface ManifestReader {
  manifest(spec: string, options: { fullMetadata: true; fullReadJson: true }): Promise<TarballManifest>;
}

const NPMJS_REGISTRIES = new Set(["https://registry.npmjs.org", "https://registry.npmjs.org/"]);

/**
 * Names the file `npm pack` writes for a package: its name without a leading `@` and with `/` as
 * `-`, then its version.
 *
 * @param identity - The package's name and version.
 * @returns The tarball's file name, such as `morpho-org-viem-dlc-0.0.20.tgz`.
 */
export function tarballFileName(identity: PackageIdentity): string {
  return `${identity.name.replace(/^@/, "").replace("/", "-")}-${identity.version}.tgz`;
}

/**
 * Checks that the path the publish job hands `npm publish` is the regular file `npm pack` names
 * for this package at the planned version. `npm publish` and pacote also take a directory, and
 * `npm publish` runs a directory's lifecycle scripts, so a build job that left a directory or a
 * symlink in the tarball's place is refused before npm reads it.
 *
 * @param path - The path the publish job publishes.
 * @param expected - The checked-out package's name at the planned version.
 * @throws If the path isn't named {@link tarballFileName}, is missing, or isn't a regular file.
 */
export function verifyTarballPath(path: string, expected: PackageIdentity): void {
  const name = tarballFileName(expected);
  if (basename(path) !== name) {
    throw new Error(`${basename(path)} is not ${name}, the tarball npm packs for this release; refusing to publish it`);
  }
  const stats = lstatSync(path, { throwIfNoEntry: false });
  if (stats === undefined) throw new Error(`${name} is missing from the build job's artifact`);
  if (!stats.isFile()) {
    throw new Error(`${name} is not a regular file, such as a directory or a symlink; refusing to publish it`);
  }
}

/**
 * Checks the identity npm reads from a tarball, as `npm pack <tarball> --dry-run --json` reports
 * it, against the package this commit declares and the version the build job planned. npm's own
 * reader is the one `npm publish` uses, so nothing here predicts how npm will parse the tarball.
 *
 * @param packed - The parsed JSON `npm pack --dry-run --json` printed.
 * @param declared - The checked-out `package.json`.
 * @param planned - The version the build job gated.
 * @throws If the tarball isn't exactly that package at that version.
 */
export function verifyTarballIdentity(packed: unknown, declared: PackageIdentity, planned: string): void {
  if (declared.version !== planned) {
    throw new Error(`package.json declares ${declared.version}, but the build job planned ${planned}`);
  }
  if (!Array.isArray(packed) || packed.length !== 1) throw new Error("npm did not describe exactly one tarball");
  const { name, version } = packed[0] as { name?: unknown; version?: unknown };
  if (name !== declared.name || version !== declared.version) {
    throw new Error(
      `the tarball holds ${String(name)}@${String(version)}, not ${declared.name}@${declared.version}; refusing to publish it`,
    );
  }
}

/**
 * Checks the tarball's package.json as `npm publish` reads it. npm 11 merges every
 * `publishConfig` key no CLI flag sets into its options before the OIDC token exchange, so a key
 * such as `proxy`, `https-proxy`, `ca` or `strict-ssl` would send that exchange through a server
 * the build chose. Only `access: "public"` and npm's own registry are allowed, and the manifest
 * must name the package this commit declares.
 *
 * @param manifest - The tarball's package.json, from {@link readTarballManifest}.
 * @param declared - The checked-out `package.json`.
 * @throws If `publishConfig` holds anything else, or the manifest names another package or version.
 */
export function verifyTarballManifest(manifest: TarballManifest, declared: PackageIdentity): void {
  const { publishConfig } = manifest;
  if (publishConfig != null) {
    if (typeof publishConfig !== "object" || Array.isArray(publishConfig)) {
      throw new Error(
        `the tarball's publishConfig is ${JSON.stringify(publishConfig)}, not an object; refusing to publish it`,
      );
    }
    for (const [key, value] of Object.entries(publishConfig)) {
      if (key === "access" && value === "public") continue;
      if (key === "registry" && typeof value === "string" && NPMJS_REGISTRIES.has(value)) continue;
      throw new Error(
        `the tarball's publishConfig sets ${key} to ${JSON.stringify(value)}, but only access "public" and registry https://registry.npmjs.org are allowed; refusing to publish it`,
      );
    }
  }
  if (manifest.name !== declared.name || manifest.version !== declared.version) {
    throw new Error(
      `the tarball's package.json names ${String(manifest.name)}@${String(manifest.version)}, not ${declared.name}@${declared.version}; refusing to publish it`,
    );
  }
}

/**
 * Loads the pacote bundled with an npm installation, the reader its `npm publish` uses.
 *
 * @param npmRoot - The global module root, as `npm root --global` prints it.
 * @throws If that npm bundles no pacote with a `manifest` function.
 */
export function loadBundledPacote(npmRoot: string): ManifestReader {
  const pacote: unknown = createRequire(join(npmRoot, "npm", "package.json"))("pacote");
  if (
    typeof pacote !== "object" ||
    pacote === null ||
    !("manifest" in pacote) ||
    typeof pacote.manifest !== "function"
  ) {
    throw new Error(`the npm under ${npmRoot} bundles no pacote manifest reader`);
  }
  return pacote as ManifestReader;
}

/**
 * Reads a tarball's package.json with the options `npm publish` reads it with.
 *
 * @param path - The tarball.
 * @param reader - npm's pacote, from {@link loadBundledPacote}.
 */
export function readTarballManifest(path: string, reader: ManifestReader): Promise<TarballManifest> {
  return reader.manifest(`file:${resolve(path)}`, { fullMetadata: true, fullReadJson: true });
}

if (import.meta.main) {
  await runStep(async () => {
    const tarball = process.argv[2];
    if (tarball === undefined) throw new Error("usage: verify-tarball.ts <tarball>");
    const path = resolve(tarball);
    const declared = JSON.parse(readFileSync("package.json", "utf8")) as PackageIdentity;
    const planned = requireEnv("VERSION");
    verifyTarballPath(path, { name: declared.name, version: planned });
    // Outside the checkout, without scripts and offline, so no package.json, .npmrc, lifecycle hook
    // or registry applies.
    const outside = { cwd: dirname(path) };
    const pack = runNpm(["pack", path, "--dry-run", "--json", "--ignore-scripts", "--offline"], outside);
    if (pack.status !== 0) throw new Error("npm could not read the tarball");
    verifyTarballIdentity(JSON.parse(pack.stdout), declared, planned);
    const root = runNpm(["root", "--global", "--offline"], outside);
    if (root.status !== 0) throw new Error("npm could not name its global module root");
    verifyTarballManifest(await readTarballManifest(path, loadBundledPacote(root.stdout.trim())), declared);
    console.log(`verified ${declared.name}@${declared.version}`);
  });
}
