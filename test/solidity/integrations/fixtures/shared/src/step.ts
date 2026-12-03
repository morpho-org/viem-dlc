// The lens every fixture project builds from the lens({ … }) form. The host has to hand the build this
// module as it is written: the method's annotations are its signature, and `: uint8` is its ABI.
import { lens, type uint8 } from "@morpho-org/viem-dlc/solidity";

export const step = lens({
  next(x: uint8): uint8 {
    const lensStepNext = x;
    return lensStepNext + 1n;
  },
});
