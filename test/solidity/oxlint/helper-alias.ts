// An internal(…) helper imported under another name: the lens may call it.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWad as scale } from "./math.js";

export const ShareLens = contract("ShareLens", {
  toAssets: pure(uint256, uint256).returns(uint256),
}).implementation({
  toAssets: (shares, price) => scale(shares, price),
});
