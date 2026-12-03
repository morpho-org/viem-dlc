/**
 * TypeScript-only syntax is erased before anything is printed: annotations, generics, `as`,
 * `satisfies`, `!`, a `this` parameter, and types declared inside a body. So a module prints the same
 * Solidity from its `.ts` source and from the `.js` a compiler made of it. A lens module is the one
 * exception: the signature of a lens method is read from its annotations, so a lens module is read
 * before a compiler erases them, and keeps them here.
 */
import { describe, expect, it } from "vitest";

import { describePairs, type ExecutedPair, IMPORTS } from "./helpers/core.js";
import { buildSnippet } from "./helpers/harness.js";

const typescript = {
  "lens.ts": `${IMPORTS}
import type { Abi } from "viem";
import { type Hex } from "viem";
import { element, Pair, SCALE, widen } from "./helpers.js";

type Amount = bigint;
interface Bounds { low: Amount; high: Amount }
declare const ambient: Amount;
export type { Amount, Bounds };

export const SpreadLens = lens({
  spread(pair: Pair): uint256 {
    const low = pair.low!;
    let high = (pair.high as Amount)!;
    const ordered = (low <= high) as boolean;
    if (!ordered!) high = low as Amount;
    return (widen<Amount>(high)! - widen(low as Amount)) * (SCALE satisfies Amount);
  },
});

export const PickLens = lens({
  pick(xs: array<uint128>, i: uint256): uint128 {
    return element(xs, i)!;
  },
});

export const LargestLens = lens({
  largest(xs: array<uint128>): uint128 {
    let best = xs[0]!;
    for (let i = 1; i < xs.length; i++) if (xs[i]! > best!) best = xs[i]!;
    return best satisfies Amount as Amount;
  },
});

export const abi: Abi | undefined = undefined;
export const empty: Hex = "0x";
`,
  "helpers.ts": `${IMPORTS}

type Amount = bigint;

export class Pair extends Struct({ low: uint128, high: uint128 }) {}

export const SCALE = 1_000n as const;

export const widen = internal(pure(uint128).returns(uint256), (x: Amount): Amount => uint256(x as Amount) satisfies Amount);
export const element = internal(
  pure([uint128], uint256).returns(uint128),
  function (this: void, xs: readonly Amount[], i: Amount): Amount {
    type Index = number;
    interface Picked { index: Index; value: Amount }
    const index = i as Amount;
    const picked = xs[Number(index) as Index]!;
    return <Amount>picked;
  },
);
`,
};

// The same modules as a compiler leaves them: every type gone, and nothing else changed, but for the
// annotations each lens method's signature is read from.
const javascript = {
  "lens.ts": `${IMPORTS}
import { element, Pair, SCALE, widen } from "./helpers.js";

export const SpreadLens = lens({
  spread(pair: Pair): uint256 {
    const low = pair.low;
    let high = pair.high;
    const ordered = low <= high;
    if (!ordered) high = low;
    return (widen(high) - widen(low)) * SCALE;
  },
});

export const PickLens = lens({
  pick(xs: array<uint128>, i: uint256): uint128 {
    return element(xs, i);
  },
});

export const LargestLens = lens({
  largest(xs: array<uint128>): uint128 {
    let best = xs[0];
    for (let i = 1; i < xs.length; i++) if (xs[i] > best) best = xs[i];
    return best;
  },
});

export const abi = undefined;
export const empty = "0x";
`,
  "helpers.js": `${IMPORTS}

export class Pair extends Struct({ low: uint128, high: uint128 }) {}

export const SCALE = 1_000n;

export const widen = internal(pure(uint128).returns(uint256), (x) => uint256(x));
export const element = internal(
  pure([uint128], uint256).returns(uint128),
  function (xs, i) {
    const index = i;
    const picked = xs[Number(index)];
    return picked;
  },
);
`,
};

const pairs: Record<string, ExecutedPair> = {
  "a module full of types: spread": {
    ts: typescript,
    lens: "SpreadLens",
    solidity: `
      struct Pair {
          uint128 low;
          uint128 high;
      }

      contract SpreadLens {
          function spread(Pair calldata pair) external view returns (uint256) {
              uint128 low = pair.low;
              uint128 high = pair.high;
              bool ordered = low <= high;
              if (!ordered) high = low;
              return (widen(high) - widen(low)) * 1000;
          }

          function widen(uint128 x) internal pure returns (uint256) {
              return uint256(x);
          }
      }
    `,
    calls: [
      { functionName: "spread", args: [{ low: 3n, high: 10n }] },
      { functionName: "spread", args: [{ low: 10n, high: 3n }] },
    ],
  },
  "a module full of types: pick": {
    ts: typescript,
    lens: "PickLens",
    solidity: `
      contract PickLens {
          function pick(uint128[] calldata xs, uint256 i) external view returns (uint128) {
              return element(xs, i);
          }

          function element(uint128[] memory xs, uint256 i) internal pure returns (uint128) {
              uint256 index = i;
              uint128 picked = xs[index];
              return picked;
          }
      }
    `,
    calls: [
      { functionName: "pick", args: [[4n, 5n, 6n], 2n] },
      { functionName: "pick", args: [[4n, 5n, 6n], 3n], reverts: true },
    ],
  },
  "a module full of types: largest": {
    ts: typescript,
    lens: "LargestLens",
    solidity: `
      contract LargestLens {
          function largest(uint128[] calldata xs) external view returns (uint128) {
              uint128 best = xs[0];
              for (uint256 i = 1; i < xs.length; i++) if (xs[i] > best) best = xs[i];
              return best;
          }
      }
    `,
    calls: [
      { functionName: "largest", args: [[4n, 9n, 6n]] },
      { functionName: "largest", args: [[]], reverts: true },
    ],
  },
};

describePairs("erasure of TypeScript-only syntax", pairs);

describe("erasure of TypeScript-only syntax: what is printed", () => {
  it("is the same from the TypeScript and from the JavaScript a compiler makes of it", async () => {
    const fromTypescript = await buildSnippet(typescript);
    const fromJavascript = await buildSnippet(javascript);
    expect(fromTypescript.lenses.map((lens) => lens.resolved.name)).toEqual(["SpreadLens", "PickLens", "LargestLens"]);
    expect(fromTypescript.lenses.map((lens) => lens.printed.solidity)).toEqual(
      fromJavascript.lenses.map((lens) => lens.printed.solidity),
    );
    expect(fromTypescript.lenses.map((lens) => lens.artifact.bytecode)).toEqual(
      fromJavascript.lenses.map((lens) => lens.artifact.bytecode),
    );
  });

  it("has none of the types, and no trace of !, as or satisfies", async () => {
    const built = await buildSnippet(typescript);
    const printed = (name: string) => built.lenses.find((lens) => lens.resolved.name === name)?.printed.solidity ?? "";
    expect(printed("PickLens")).toContain("uint128 picked = xs[index];");
    expect(printed("SpreadLens")).toContain("return (widen(high) - widen(low)) * (1000);");
    for (const {
      printed: { solidity },
    } of built.lenses) {
      expect(solidity).not.toMatch(/Amount|Index|Bounds|Picked|ambient|satisfies|\bas\b|readonly|this/);
      expect(solidity).not.toContain("]!");
    }
  });
});
