// The same plain function, reached through export *, and a second one read off a namespace.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

import * as math from "./barrel-star.js";
import { mulWadPlain } from "./barrel-star.js";

export const ShareLens = contract("ShareLens", {
  toAssets: pure(uint256, uint256).returns(uint256),
  halved: pure(uint256).returns(uint256),
}).implementation({
  toAssets: (shares, price) => mulWadPlain(shares, price),
  halved: (shares) => math.halfPlain(shares),
});
