// withSolidity takes a configuration typed as Next types it, and gives back the caller's type.
import type { NextConfig } from "next";

import { withSolidity } from "../../../../src/solidity/build/adapters/next.js";

type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const same = <A, B>(_same: Same<A, B>) => {};

const config: NextConfig = {
  reactStrictMode: true,
  turbopack: { rules: { "*.svg": { loaders: ["svg-loader"], as: "*.js" } } },
};
// What comes back is a Next configuration still: it is exported as one, and reads as one.
export const wrapped: NextConfig = withSolidity(config);
const kept = withSolidity(config);
same<typeof kept.reactStrictMode, NextConfig["reactStrictMode"]>(true);

// A configuration written in place keeps its own type, and none at all is an empty one.
export const inPlace = withSolidity({ reactStrictMode: true });
same<typeof inPlace.reactStrictMode, boolean>(true);
withSolidity();
// @ts-expect-error a configuration is an object
withSolidity("next.config.ts");
