// An internal(…) helper imported under another name, called in the method of a lens written with lens({ … }).
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWad as scale } from "./math.js";

export const assetsOf = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return scale(shares, price);
  },
});
