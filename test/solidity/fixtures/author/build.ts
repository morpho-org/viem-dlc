import { buildLenses } from "@morpho-org/viem-dlc/solidity/build";

import { exposureFor, positionFor, sharesFor, splitFor } from "./src/lenses.ts";
import { vaultAbi } from "./src/vault.ts";

buildLenses(
  {
    sharesFor: { define: sharesFor, abis: [vaultAbi] },
    positionFor: { define: positionFor, abis: [vaultAbi] },
    splitFor: { define: splitFor, abis: [vaultAbi, vaultAbi] },
    exposureFor: { define: exposureFor, abis: [vaultAbi] },
  },
  "generated",
);
