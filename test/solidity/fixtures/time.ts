/** A lens on its own module, which reads the block it runs in. */
import { view } from "@morpho-org/viem-dlc/solidity";

export const timeOf = view("timeOf(uint256 x) returns (uint256)").using({})`return block.timestamp + x;`;
