// Callees the build cannot follow: an import that names no file, and a global.
import { contract, pure, uint256 } from "@morpho-org/viem-dlc/solidity";

// @ts-expect-error: the module is missing on purpose
import { clamp } from "./missing.js";

export const ClampLens = contract("ClampLens", {
  clamped: pure(uint256).returns(uint256),
  larger: pure(uint256, uint256).returns(uint256),
}).implementation({
  clamped: (x) => clamp(x),
  // @ts-expect-error: Math.max takes numbers
  larger: (a, b) => Math.max(a, b),
});
