// Everything a body may call: built-ins, interface calls, a library, struct constructors and conversions.
import {
  abi,
  address,
  bytes32,
  contract,
  iface,
  keccak256,
  library,
  pure,
  require,
  Struct,
  uint8,
  uint256,
  view,
} from "@morpho-org/viem-dlc/solidity";

import * as math from "./math.js";

class Position extends Struct({ shares: uint256, assets: uint256, decimals: uint8, id: bytes32 }) {}

const IERC20 = iface({
  balanceOf: view(address).returns(uint256),
  decimals: view().returns(uint8),
});
const IERC4626 = iface({
  convertToAssets: view(uint256).returns(uint256),
});

const Units = library("Units", {
  scaled: pure(uint256).returns(uint256),
}).implementation({
  scaled: (x) => x * 2n,
});

export const VaultLens = contract("VaultLens", {
  positionOf: view(address, address).returns(Position),
}).implementation({
  positionOf(vault, owner) {
    require(vault !== address(0), "no vault");
    const position = new Position();
    position.shares = IERC20(vault).balanceOf(owner);
    position.assets = math.mulWad(Units.scaled(IERC4626(vault).convertToAssets(position.shares)), uint256(math.WAD));
    position.decimals = IERC20(vault, { gas: 30000n }).decimals();
    position.id = keccak256(abi.encode(vault, owner));
    return position;
  },
});
