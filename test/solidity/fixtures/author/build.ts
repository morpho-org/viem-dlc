import { buildLenses } from "@morpho-org/viem-dlc/solidity/build";

await buildLenses({ include: ["src/markets.ts", "src/vaults.ts", "src/portfolio.ts"], outDir: "generated" });
