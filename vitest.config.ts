import { fileURLToPath } from "node:url";

import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    // Lens modules import the package by its name; in this repository that is the source.
    alias: {
      "@morpho-org/viem-dlc/actions": fileURLToPath(new URL("./src/actions/index.ts", import.meta.url)),
      "@morpho-org/viem-dlc/solidity": fileURLToPath(new URL("./src/solidity/index.ts", import.meta.url)),
    },
  },
  test: {
    globals: true,
    environment: "node",
    // Pinned rather than left to the default glob, which would reach into `playground/` -- its own
    // pnpm project, whose dependencies this runner cannot resolve.
    include: ["test/**/*.test.ts"],
  },
  benchmark: {
    include: ["test/bench/**/*.bench.ts"],
  },
});
