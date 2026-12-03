// An internal(…) helper imported under another name: the lens may call it.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWad as scale } from "./math.js";

export const ShareLens = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return scale(shares, price);
  },
});
