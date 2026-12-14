# Spike: inline lens extractor

Throwaway prototype, not part of the package. It answers one question: how hard is it to build lenses
written inline in ordinary application modules, without importing those modules?

`buildInlineLenses(dirs, outDir)`:

1. **scan** — finds source files under `dirs` that import `@morpho-org/viem-dlc/solidity`.
2. **analyze** (`oxc-parser`) — per file: imports, exports, top-level declarations, and the identifiers each
   one references (outside type positions). Roots are exported top-level consts whose initializer chain
   starts at `view` (aliased or through a namespace import), at another lens (`x.rename()`), or at a local
   helper that returns one.
3. **extract** — takes the transitive closure over top-level bindings and imports, following imports of
   repository files (`oxc-resolver`: extensionless and `.js`→`.ts` specifiers, tsconfig `paths`, package
   `exports`/`imports`) and slicing them too. Packages are not sliced. Each slice is the file with
   everything else blanked to spaces, so every kept line and column stays where it was.
4. **load** — evaluates the slices in-process through `module.registerHooks`, each under its own file
   URL plus `?lens-slice`. This keeps `import.meta`, relative `contract()` paths and the stack positions
   the build uses for solc errors. Packages load through Node's own resolver.
5. **build** — passes the evaluated lenses to `buildNamespace`.

It refuses, with a file:line error, any of these in what a lens reaches: dynamic `import()`, `require`,
JSX, an enum or namespace, a default-exported lens, two lenses with the same name, a dropped top-level
statement that touches a kept binding, and a `view()` that no exported lens reaches. It drops bare
side-effect imports.
