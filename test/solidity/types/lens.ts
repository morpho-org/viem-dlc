// A lens written with lens({ … }) is typed from its method alone: the ABI viem reads is computed from the
// parameters' annotations and the return annotation, with no plugin and no generated declaration.
//
// This file is compiled twice: by `pnpm typecheck` against the source, and by the test suite inside a
// clean project that installs the packed package (see ../integrations/consumer-types.test.ts). It imports
// only what such a project has.
import {
  address,
  array,
  type bool,
  type bytes32,
  iface,
  immutable,
  lens,
  require,
  Struct,
  uint8,
  uint64,
  type uint128,
  uint256,
  view,
} from "@morpho-org/viem-dlc/solidity";
import {
  type Address,
  type ContractFunctionArgs,
  type ContractFunctionName,
  type ContractFunctionReturnType,
  createPublicClient,
  getContract,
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

// ---- captures, composition and each -----------------------------------------------------------------------------
export const IERC4626 = iface({
  balanceOf: view(address).returns(uint256),
  convertToAssets: view(uint256).returns(uint256),
});
const vault = immutable(IERC4626);
class Position extends Struct({ shares: uint256, assets: uint256 }) {}

export const sharesOf = lens(
  { vault },
  {
    sharesOf(owner: address): uint256 {
      return vault.balanceOf(owner);
    },
  },
);

export const positionOf = lens(
  { vault },
  {
    positionOf(owner: address): Position {
      // A lens is called like the method it is, with the method's types.
      const shares = sharesOf(owner);
      expectTrue<Equal<typeof shares, uint256>>();
      return new Position({ shares, assets: vault.convertToAssets(shares) });
    },
  },
);

const owners: readonly Address[] = [];
const erc4626 = [
  {
    type: "function",
    name: "balanceOf",
    stateMutability: "view",
    inputs: [{ type: "address" }],
    outputs: [{ type: "uint256" }],
  },
  {
    type: "function",
    name: "convertToAssets",
    stateMutability: "view",
    inputs: [{ type: "uint256" }],
    outputs: [{ type: "uint256" }],
  },
  { type: "function", name: "asset", stateMutability: "view", inputs: [], outputs: [{ type: "address" }] },
] as const;
const erc20 = [
  {
    type: "function",
    name: "balanceOf",
    stateMutability: "view",
    inputs: [{ type: "address" }],
    outputs: [{ type: "uint256" }],
  },
] as const;
const VAULT: Address = "0x00000000000000000000000000000000000000aa";
const vaultContract = getContract({ address: VAULT, abi: erc4626, client });

// The results are the method's return type as viem gives it, in a dense array, and the indices skipped.
export const positions = positionOf.each(client, owners, { with: { vault: vaultContract }, blockNumber: 1n });
expectTrue<Equal<Awaited<typeof positions>, { results: { shares: bigint; assets: bigint }[]; skipped: number[] }>>();
export const shares = sharesOf.each(client, owners, { with: { vault: VAULT } });
expectTrue<Equal<Awaited<typeof shares>, { results: bigint[]; skipped: number[] }>>();
expectTrue<Equal<Equal<Awaited<typeof shares>["results"], unknown[]>, false>>();
// The one argument of each element is the method's parameter, as viem takes it.
expectTrue<Equal<Parameters<typeof sharesOf.each>[1], readonly Address[]>>();
// A lens without captures takes no with, and its options are optional.
export const steps = stepped.each(client, [1, 2, 3]);
expectTrue<Equal<Awaited<typeof steps>, { results: number[]; skipped: number[] }>>();
stepped.each(client, [1], { blockTag: "latest", batch: { compress: true } });

// A capture of an interface is an address, or a contract whose ABI declares the interface's functions.
sharesOf.with({ vault: VAULT });
sharesOf.with({ vault: vaultContract });
sharesOf.with({ vault: { address: VAULT, abi: erc4626 } });
export const bound = client.readContract({
  ...positionOf.with({ vault: VAULT }),
  functionName: "positionOf",
  args: [VAULT],
});
expectTrue<Equal<Awaited<typeof bound>, { shares: bigint; assets: bigint }>>();

// @ts-expect-error this contract's ABI does not declare convertToAssets, which the interface calls
sharesOf.with({ vault: { address: VAULT, abi: erc20 } });
// @ts-expect-error the same, given to each
positionOf.each(client, owners, { with: { vault: getContract({ address: VAULT, abi: erc20, client }) } });
// @ts-expect-error a lens with captures is given them
sharesOf.with();
// @ts-expect-error a lens with captures is given them by each too
sharesOf.each(client, owners);
// @ts-expect-error a capture the lens does not list
sharesOf.with({ vault: VAULT, other: VAULT });
// @ts-expect-error a capture of an interface is an address, not a number
sharesOf.with({ vault: 1n });
// @ts-expect-error an element is the method's parameter: an address, not a bigint
sharesOf.each(client, [1n], { with: { vault: VAULT } });
// @ts-expect-error a lens without captures takes no with
stepped.each(client, [1], { with: {} });
// A method that does not take exactly one parameter is not read element by element.
expectTrue<Equal<typeof quoted.each, never>>();

// An elementary capture is the value viem encodes for its type.
const scale = immutable(uint8);
export const scaled = lens(
  { scale },
  {
    scaleOf(x: uint256): uint256 {
      return x * uint256(scale);
    },
  },
);
expectTrue<Equal<Parameters<typeof scaled.with>[0]["scale"], number>>();
scaled.with({ scale: 2 });
// @ts-expect-error a uint8 capture is a number, and this is a bigint
scaled.with({ scale: 2n });

// ---- arrays: array<T> in a parameter and a return value ----------------------------------------------------------
// In the body an array is indexed and has a length; viem takes and gives a readonly array of the element.
export const summed = lens({
  sum(xs: array<uint256>): uint256 {
    let total = 0n;
    for (let i = 0; i < xs.length; i++) total += xs[i]!;
    expectTrue<Equal<typeof xs.length, number>>();
    return total;
  },
});
type Summed = typeof summed.abi;
expectTrue<Equal<ContractFunctionArgs<Summed, "view", "sum">, readonly [readonly bigint[]]>>();
expectTrue<Equal<ContractFunctionReturnType<Summed, "view", "sum">, bigint>>();
client.readContract({ ...summed.with(), functionName: "sum", args: [[1n, 2n]] });
// @ts-expect-error a uint256 element is a bigint, and this is a number
client.readContract({ ...summed.with(), functionName: "sum", args: [[1, 2]] });

export const ranged = lens({
  range(n: uint256): array<uint64> {
    const out = array(uint64, n);
    for (let i = 0; i < out.length; i++) out[i] = uint64(i);
    return out;
  },
});
export const rangedResult = client.readContract({ ...ranged.with(), functionName: "range", args: [3n] });
expectTrue<Equal<Awaited<typeof rangedResult>, readonly bigint[]>>();

// Nested arrays, and arrays of structs, are arrays of what viem gives each element.
class Range extends Struct({ low: uint256, high: uint256 }) {}

export const transposed = lens({
  transpose(rows: array<array<uint8>>): array<array<uint8>> {
    const first: uint8 = rows[0]![0]!;
    const out = array([uint8], rows.length);
    out[0] = array(uint8, first);
    return out;
  },
});
type Transposed = typeof transposed.abi;
expectTrue<Equal<ContractFunctionArgs<Transposed, "view", "transpose">, readonly [readonly (readonly number[])[]]>>();
expectTrue<Equal<ContractFunctionReturnType<Transposed, "view", "transpose">, readonly (readonly number[])[]>>();

export const widths = lens({
  widths(ranges: array<Range>): array<Range> {
    const out = array(Range, ranges.length);
    for (let i = 0; i < ranges.length; i++) out[i] = new Range({ low: 0n, high: ranges[i]!.high - ranges[i]!.low });
    return out;
  },
});
type Widths = typeof widths.abi;
expectTrue<
  Equal<ContractFunctionArgs<Widths, "view", "widths">, readonly [readonly { low: bigint; high: bigint }[]]>
>();
expectTrue<Equal<ContractFunctionReturnType<Widths, "view", "widths">, readonly { low: bigint; high: bigint }[]>>();

// ---- several return values: a tuple ----------------------------------------------------------------------------
export const divMod = lens({
  divMod(a: uint256, b: uint256): [uint256, uint256] {
    return [a / b, a % b];
  },
});
type DivMod = typeof divMod.abi;
expectTrue<Equal<ContractFunctionReturnType<DivMod, "view", "divMod">, readonly [bigint, bigint]>>();
export const divModResult = client.readContract({ ...divMod.with(), functionName: "divMod", args: [7n, 2n] });
expectTrue<Equal<Awaited<typeof divModResult>, readonly [bigint, bigint]>>();

// A lens called in another lens's body gives its values as a tuple, destructured with their types.
export const remainder = lens({
  remainderOf(a: uint256, b: uint256): uint256 {
    const [q, r] = divMod(a, b);
    expectTrue<Equal<typeof q, uint256>>();
    expectTrue<Equal<typeof r, uint256>>();
    return r;
  },
});

// Values of different types keep each its own viem type, in order.
export const halved = lens({
  halve(x: uint256): [uint128, bool] {
    return [x / 2n, x % 2n === 1n];
  },
});
type Halved = typeof halved.abi;
expectTrue<Equal<ContractFunctionReturnType<Halved, "view", "halve">, readonly [bigint, boolean]>>();
// each reads a method that gives one value, so a lens that gives a tuple has none.
expectTrue<Equal<typeof halved.each, never>>();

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

lens({
  // @ts-expect-error a JavaScript array names no Solidity type: an array of T is array<T>
  raw(xs: uint8[]): uint256 {
    return uint256(xs.length);
  },
});
lens({
  // @ts-expect-error one return value is annotated without the brackets
  one(x: uint256): [uint256] {
    return [x];
  },
});
lens({
  // @ts-expect-error a parameter is one value, not a tuple
  both(pair: [uint256, uint256]): uint256 {
    return pair[0];
  },
});

// ---- a method that returns nothing ----------------------------------------------------------------------------
export const validated = lens({
  validate(x: uint256): void {
    require(x > 0n, "zero");
  },
});
type Validated = typeof validated.abi;
expectTrue<Equal<ContractFunctionName<Validated, "view">, "validate">>();
expectTrue<Equal<ContractFunctionArgs<Validated, "view", "validate">, readonly [bigint]>>();
expectTrue<Equal<ContractFunctionReturnType<Validated, "view", "validate">, void>>();
