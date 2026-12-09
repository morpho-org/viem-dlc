import { buildLenses } from "@morpho-org/viem-dlc/solidity/build";

await buildLenses(new URL("./src/lenses.ts", import.meta.url), "generated");
