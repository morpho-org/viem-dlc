// Callees the build cannot follow: an import that names no file, and a global.
import { lens, type uint256 } from "@morpho-org/viem-dlc/solidity";

// @ts-expect-error: the module is missing on purpose
import { clamp } from "./missing.js";

export const ClampLens = lens({
  clamped(x: uint256): uint256 {
    return clamp(x);
  },
});

export const LargerLens = lens({
  larger(a: uint256, b: uint256): uint256 {
    // @ts-expect-error: Math.max takes numbers
    return Math.max(a, b);
  },
});
