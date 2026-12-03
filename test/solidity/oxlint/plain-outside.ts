// The plain function called outside any lens is ordinary TypeScript.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWad, mulWadPlain } from "./math.js";

export const preview = (shares: uint256, price: uint256) => mulWadPlain(shares, price);

export const ShareLens = contract("ShareLens", {
  toAssets: pure(uint256, uint256).returns(uint256),
}).implementation({
  toAssets: (shares, price) => mulWad(shares, price),
});
