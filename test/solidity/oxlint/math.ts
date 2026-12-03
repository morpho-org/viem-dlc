// Fixed-point helpers for the lint fixtures: one declared with internal(…), and plain functions of the
// same signature. Nothing here is run.
import { internal, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

export const WAD = 10n ** 18n;

export const mulWad = internal(pure(uint256, uint256).returns(uint256), (x, y) => (x * y) / WAD);

export function mulWadPlain(x: uint256, y: uint256): uint256 {
  return uint256((x * y) / WAD);
}

export const halfPlain = (x: uint256): uint256 => uint256(x / 2n);
