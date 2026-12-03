// The plain function called outside any lens is ordinary TypeScript.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWad, mulWadPlain } from "./math.js";

export const preview = (shares: uint256, price: uint256) => mulWadPlain(shares, price);

export const ShareLens = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return mulWad(shares, price);
  },
});
