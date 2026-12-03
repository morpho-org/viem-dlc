// A plain function of the same signature, imported directly.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWadPlain } from "./math.js";

export const ShareLens = contract("ShareLens", {
  toAssets: pure(uint256, uint256).returns(uint256),
}).implementation({
  toAssets: (shares, price) => mulWadPlain(shares, price),
});
