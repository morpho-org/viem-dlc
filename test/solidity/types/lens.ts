// A lens written with lens({ … }) is typed from its method alone: the ABI viem reads is computed from the
// parameters' annotations and the return annotation, with no plugin and no generated declaration.
//
// This file is compiled twice: by `pnpm typecheck` against the source, and by the test suite inside a
// clean project that installs the packed package (see ../integrations/consumer-types.test.ts). It imports
// only what such a project has.
import {
  address,
  type bytes32,
  lens,
  require,
  Struct,
  uint8,
  type uint128,
  uint256,
} from "@morpho-org/viem-dlc/solidity";
import {
  type Address,
  type ContractFunctionArgs,
  type ContractFunctionName,
  type ContractFunctionReturnType,
  createPublicClient,
  type Hex,
  http,
} from "viem";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const expectTrue = <T extends true>(): T => true as T;

const client = createPublicClient({ transport: http("http://127.0.0.1:8545") });

// ---- the vertical slice ---------------------------------------------------------------------------------
export const doubled = lens({
  double(x: uint128): uint256 {
    return uint256(x) * 2n;
  },
});
type Doubled = typeof doubled.abi;

// The one function name is "double", exactly.
expectTrue<Equal<ContractFunctionName<Doubled, "view">, "double">>();
// A uint128 is a bigint to viem, and so is a uint256: exactly bigint, not unknown, any or a union.
expectTrue<Equal<ContractFunctionArgs<Doubled, "view", "double">, readonly [bigint]>>();
expectTrue<Equal<ContractFunctionReturnType<Doubled, "view", "double">, bigint>>();

export const doubledResult = client.readContract({ ...doubled.with(), functionName: "double", args: [21n] });
expectTrue<Equal<Awaited<typeof doubledResult>, bigint>>();
// A result widened to unknown or to any would pass an assignability check. These would not.
expectTrue<Equal<Equal<Awaited<typeof doubledResult>, unknown>, false>>();
expectTrue<Equal<Equal<Awaited<typeof doubledResult>, number | bigint>, false>>();

// @ts-expect-error the lens has no function of this name
client.readContract({ ...doubled.with(), functionName: "triple", args: [21n] });
// @ts-expect-error a uint128 argument is a bigint, and this is a number
client.readContract({ ...doubled.with(), functionName: "double", args: [21] });
// @ts-expect-error the function takes one argument
client.readContract({ ...doubled.with(), functionName: "double", args: [] });
// @ts-expect-error a lens written this way has no immutables to give
doubled.with({});

// ---- uint8 is a number to viem: an integer is not widened to bigint ------------------------------------------
export const stepped = lens({
  next(x: uint8): uint8 {
    return x + 1n;
  },
});
type Stepped = typeof stepped.abi;
expectTrue<Equal<ContractFunctionArgs<Stepped, "view", "next">, readonly [number]>>();
expectTrue<Equal<ContractFunctionReturnType<Stepped, "view", "next">, number>>();
// The check a design that widens every integer to bigint fails.
expectTrue<Equal<Equal<ContractFunctionReturnType<Stepped, "view", "next">, bigint>, false>>();

export const steppedResult = client.readContract({ ...stepped.with(), functionName: "next", args: [254] });
expectTrue<Equal<Awaited<typeof steppedResult>, number>>();
// @ts-expect-error a uint8 argument is a number, and this is a bigint
client.readContract({ ...stepped.with(), functionName: "next", args: [254n] });

// ---- a struct class is an object of exactly its fields, each with viem's type --------------------------------
class Quote extends Struct({ decimals: uint8, price: uint256, feed: address }) {}

export const quoted = lens({
  quote(decimals: uint8, price: uint256): Quote {
    const o = new Quote();
    o.decimals = decimals;
    o.price = price;
    return o;
  },
});
export const quotedResult = client.readContract({ ...quoted.with(), functionName: "quote", args: [18, 1n] });
expectTrue<Equal<Awaited<typeof quotedResult>, { decimals: number; price: bigint; feed: Address }>>();
expectTrue<Equal<keyof Awaited<typeof quotedResult>, "decimals" | "price" | "feed">>();
expectTrue<Equal<Awaited<typeof quotedResult>["decimals"], number>>();
expectTrue<Equal<Awaited<typeof quotedResult>["price"], bigint>>();

// A struct is a parameter too, and the other elementary types are what viem gives each.
export const described = lens({
  describe(q: Quote, _id: bytes32, live: boolean, label: string): address {
    require(live, label);
    return q.feed;
  },
});
type Described = typeof described.abi;
expectTrue<
  Equal<
    ContractFunctionArgs<Described, "view", "describe">,
    readonly [{ decimals: number; price: bigint; feed: Address }, Hex, boolean, string]
  >
>();
expectTrue<Equal<ContractFunctionReturnType<Described, "view", "describe">, Address>>();

// ---- what the editor refuses ------------------------------------------------------------------------------------
lens({
  // @ts-expect-error bigint has no width, so it names no Solidity type
  raw(x: bigint): uint256 {
    return x;
  },
});
lens({
  // @ts-expect-error number names no Solidity type
  raw(x: uint8): number {
    return Number(x);
  },
});
lens({
  widen(x: uint8): uint256 {
    // @ts-expect-error a method of a lens has no this
    return this.widen(x);
  },
});
