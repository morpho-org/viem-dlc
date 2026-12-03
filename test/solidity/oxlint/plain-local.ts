// Plain functions of the lens's own module: a declaration, and a const holding an arrow function.
import { lens, uint256 } from "@morpho-org/viem-dlc/solidity";

function double(x: uint256): uint256 {
  return uint256(x * 2n);
}

const triple = (x: uint256): uint256 => uint256(x * 3n);

export const DoubleLens = lens({
  doubled(x: uint256): uint256 {
    return double(x);
  },
});

export const TripleLens = lens({
  tripled(x: uint256): uint256 {
    const y = triple(x);
    return y;
  },
});
