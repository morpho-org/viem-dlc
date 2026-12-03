// The same plain function, reached through export { … } from.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

import { mulWadPlain as scale } from "./barrel-named.js";

export const ShareLens = contract("ShareLens", {
  toAssets: pure(uint256, uint256).returns(uint256),
}).implementation({
  toAssets(shares, price) {
    return scale(shares, price);
  },
});
