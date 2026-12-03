// The same plain function, reached through export { … } from.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWadPlain as scale } from "./barrel-named.js";

export const ShareLens = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return scale(shares, price);
  },
});
