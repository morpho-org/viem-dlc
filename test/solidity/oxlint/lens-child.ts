// A lens that calls two other lenses in its method: one of this module, and one imported under another name.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import { assetsOf as priced } from "./lens-helper-alias.js";

const doubled = lens({
  double(x: uint256): uint256 {
    return x * 2n;
  },
});

export const pricedTwice = lens({
  twice(shares: uint256, price: uint256): uint256 {
    return doubled(priced(shares, price));
  },
});
