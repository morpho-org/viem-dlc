// A plain function called in the method of a lens written with lens({ … }).
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWadPlain } from "./math.js";

export const assetsOf = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return mulWadPlain(shares, price);
  },
});
