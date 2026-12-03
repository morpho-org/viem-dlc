// A lens tsc accepts and solc rejects, for the check command's error format: an arithmetic result is a
// plain bigint to tsc, and a uint256 to solc. Nothing imports this module.
import { lens, type uint128, type uint256 } from "@morpho-org/viem-dlc/solidity";

export const BrokenLens = lens({
  narrow(x: uint256): uint128 {
    return x + 1n;
  },
});
