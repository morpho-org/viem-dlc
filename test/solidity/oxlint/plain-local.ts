// Plain functions of the lens's own module: a declaration, and a const holding an arrow function.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

function double(x: uint256): uint256 {
  return uint256(x * 2n);
}

const triple = (x: uint256): uint256 => uint256(x * 3n);

export const ScaleLens = contract("ScaleLens", {
  doubled: pure(uint256).returns(uint256),
  tripled: pure(uint256).returns(uint256),
}).implementation({
  doubled: (x) => double(x),
  tripled(x) {
    const y = triple(x);
    return y;
  },
});
