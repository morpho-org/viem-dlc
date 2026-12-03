// The same plain function, reached through export *, and a second one read off a namespace.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

import * as math from "./barrel-star.js";
import { mulWadPlain } from "./barrel-star.js";

export const ShareLens = lens({
  toAssets(shares: uint256, price: uint256): uint256 {
    return mulWadPlain(shares, price);
  },
});

export const HalfLens = lens({
  halved(shares: uint256): uint256 {
    return math.halfPlain(shares);
  },
});
