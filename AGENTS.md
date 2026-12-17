# viem-dlc

`@morpho-org/viem-dlc` has a temporary exemption from root [`AGENTS.md`](https://github.com/morpho-org/sdks/blob/main/AGENTS.md) §1–§9 and the SDK-only checks that enforce them, recorded in [`docs/EXCEPTIONS.md`](https://github.com/morpho-org/sdks/blob/main/docs/EXCEPTIONS.md#viem-dlc-house-rules). Until it adopts those rules, it keeps its own conventions and its own checks.

Root §10 CI/release security, signed commits and the public content scan apply here as to every package, and so do these release and supply-chain rules inside §1–§9: §2 rule 9, a written justification for each new runtime dependency; from §6, `@param` tags that name the function's real parameters (`lint:jsdoc-params`); from §7, Changesets, public changeset text (no internal ticket keys, internal links, PR links or author credits), the dependent package bump audit, the Cantina audit with its public report on every major release, out-of-band patches for critical CVEs, and the release-age dependency policy, except the pre-install check its public-workflow entry in `docs/EXCEPTIONS.md` waives; and from §8, never pushing with `--no-verify`. There the root wins. The installs in this package's public `check.yml`, `pages.yml` and `release.yml` skip that pre-install check only while the conditions of the [viem-dlc public workflow release-age check](https://github.com/morpho-org/sdks/blob/main/docs/EXCEPTIONS.md#viem-dlc-public-workflow-release-age-check) entry hold.

When the package meets a root rule or passes a root check, narrow the exemption and drop that check's exclusion of `packages/viem-dlc` in the same PR. Once the exemption is gone, this file refines the root like every other package's.

## Release scripts

`.github/workflows/release.yml` keeps its decisions in `scripts/publish/`, tested under `test/scripts/publish/`. The workflow runs them with `node` before anything is installed, and its publish job installs nothing, so they import Node built-ins only. `verify-tarball.ts` also loads the pacote bundled with the npm that publishes, the reader `npm publish` uses, never an installed one.

## Dependency overrides

`package.json` can't hold comments, so the reason for each `overrides` entry lives here. Each entry fixes an advisory in this repository's own installs only: overrides never reach consumers, whose package manager resolves the published `dependencies` and peers itself. Drop an entry, and its row, once every parent's own range excludes the vulnerable versions, and relock that project's `bun.lock` in the same change.

`package.json`:

| Override | Advisory | Parent that allows the vulnerable version |
| --- | --- | --- |
| `undici: ^6.29.2` | GHSA-xjj6-f33q-929c, GHSA-4qv8-2p9j-2685, GHSA-fgj4-8x8v-fqhm, GHSA-h5rf-4xrf-76mc, GHSA-5p8q-mfqp-v63m, GHSA-qfv9-2fjm-5p4m | `@vercel/blob` accepts `^6.23.0` |
| `zod: ^4.6.6` | GHSA-mrhx-c7xc-m3w5 | `@vercel/cli-config`, reached through `@vercel/blob` and `@vercel/oidc`, pins `4.1.11` |
| `vite: ^7.3.8` | GHSA-p4f5-76q4-ffq7, AIKIDO-2026-137384: `server.fs.deny` bypasses, path traversal, launch-editor UNC disclosure | Vitest accepts `^6.0.0 \|\| ^7.0.0 \|\| ^8.0.0` |
| `ws: 8.23.0` | GHSA-37g9-w4hg-h9qr, AIKIDO-2026-844803 | viem pins `8.21.0` |
| `tinyexec: 1.4.0` | AIKIDO-2026-919131, AIKIDO-2026-687044 | Vitest accepts `^1.0.2` |
| `cross-spawn: ^7.1.1` | GHSA-ghv9-86vm-4v8m, GHSA-m6qr-m48x-3xhh, GHSA-w3gc-668g-rf8f | ESLint accepts `^7.0.6`, and execa, which `@vercel/blob` reaches through `@vercel/oidc` and `@vercel/cli-exec`, accepts `^7.0.3` |
| `tmp: ^0.2.7` | GHSA-ph9p-34f9-6g65, GHSA-52f5-9888-hmc6 | solc pins `0.0.33` |

`playground/package.json` restates the entries its tree needs, because Bun reads overrides only from the project it installs. `undici`, `zod`, `tinyexec` and `cross-spawn` don't enter the playground's tree, so it has no entry for them:

| Override | Advisory | Parent that allows the vulnerable version |
| --- | --- | --- |
| `tmp: ^0.2.7` | GHSA-ph9p-34f9-6g65, GHSA-52f5-9888-hmc6, GHSA-7c78-jf6q-g5cm | solc pins `0.2.6` |
| `ws: 8.23.0` | GHSA-37g9-w4hg-h9qr, AIKIDO-2026-844803 | viem pins `8.21.0` |
| `vite: ^7.3.8` | GHSA-p4f5-76q4-ffq7, AIKIDO-2026-137384 | The playground's own devDependency already asks for `^7.3.8`; the override also holds the `vite` peer of `unplugin`, through soltag, which accepts any version |
| `source-map-js: ^1.2.2` | GHSA-68fv-2mgg-jv7q | PostCSS accepts `^1.2.1` |
| `semver: ^5.7.3` | GHSA-rfgr-cjwv-66j6 | solc accepts `^5.5.0` |

The [morpho-org/sdks](https://github.com/morpho-org/sdks) monorepo installs this package's dev tree from its root `bun.lock`, where only root overrides apply. Its root `"zod@4.1.11": "4.6.7"` is the `zod` row above: drop both once `@vercel/cli-config` moves off `4.1.11`.
