// A plain function of the same signature, imported directly.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWadPlain } from "./math.js";

export const ShareLens = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return mulWadPlain(shares, price);
  },
});
