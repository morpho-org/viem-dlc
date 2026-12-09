/** Type checks only, never run: what an author's TypeScript sees before anything is built. */
import { mapLensResults } from "@morpho-org/viem-dlc/actions";
import { type BuiltLens, type LensClient, struct, view } from "@morpho-org/viem-dlc/solidity";
import type { Abi, Address, Hex } from "viem";

import { tokenAbi, vaultAbi } from "./abis.ts";
import { sharesOf as sourceSharesOf } from "./lenses.ts";
import {
  type adaptersOf,
  type balancesOf,
  type legsOf,
  type MockVault,
  type marketOf,
  type nameOf,
  positionOf,
  sharesOf,
  splitOf,
  vaultOf,
} from "#lenses";

type Equal<a, b> = (<t>() => t extends a ? 1 : 2) extends <t>() => t extends b ? 1 : 2 ? true : false;
type Expect<_ extends true> = true;
type ContractsOf<lens> =
  BuiltLens<lens> extends (client: never, parameters: infer p extends { contracts?: unknown }) => unknown
    ? p["contracts"]
    : never;

const answer = view("answerOf(uint256 x) returns (uint256)").using({})`return x + 42;`;
const Leg = struct("Leg { address token; uint256 amount; }");
const fixed = view("fixedOf(uint256[3] xs) returns (Leg[2])").using({
  Leg,
})`return [Leg(address(0), xs[0]), Leg(address(0), xs[1])];`;
const missing = view("missingOf(Key key) returns (uint256)").using({})`return 0;`;

export async function reads(client: LensClient, vault: Address, owner: Address) {
  const one = await positionOf(client, { args: [owner], contracts: { vault }, blockTag: "latest" });
  const split = await splitOf(client, { args: [owner, owner], contracts: { vault, source: vault }, batch: {} });

  type _args = Expect<Equal<Parameters<typeof positionOf>[1]["args"], readonly Address[]>>;
  type _contracts = Expect<Equal<Parameters<typeof positionOf>[1]["contracts"], { vault: Address }>>;
  type _merged = Expect<Equal<Parameters<typeof splitOf>[1]["contracts"], { source: Address; vault: Address }>>;
  type _none = Expect<Equal<ContractsOf<typeof answer>, undefined>>;
  type _results = Expect<Equal<typeof one, { results: { shares: bigint; assets: bigint }[]; skipped: number[] }>>;
  type _split = Expect<Equal<typeof split.results, { shares: bigint; assets: bigint }[]>>;
  type _contract = Expect<Equal<typeof MockVault, { abi: Abi; bytecode: Hex; deployedBytecode: Hex }>>;
  type _perItem = Expect<Equal<Parameters<typeof adaptersOf>[1]["contracts"], undefined>>;
  type _addresses = Expect<Equal<Awaited<ReturnType<typeof adaptersOf>>["results"], (readonly Address[])[]>>;
  type _library = Expect<Equal<Awaited<ReturnType<typeof nameOf>>["results"], string[]>>;
  type _contractSlot = Expect<Equal<Parameters<typeof legsOf>[1]["contracts"], { vault: Address }>>;
  type Leg = { token: Address; amount: bigint };
  type _key = Expect<Equal<Parameters<typeof balancesOf>[1]["args"], readonly { id: Hex; user: Address }[]>>;
  type _nested = Expect<
    Equal<Awaited<ReturnType<typeof balancesOf>>["results"], { total: bigint; legs: readonly Leg[] }[]>
  >;
  type _rootArray = Expect<Equal<Awaited<ReturnType<typeof legsOf>>["results"], (readonly Leg[])[]>>;
  type Market = {
    id: Hex;
    params: readonly { loan: Address; lltv: bigint }[];
    last: { from: Address; amount: bigint };
  };
  type _declared = Expect<Equal<Awaited<ReturnType<typeof marketOf>>["results"], Market[]>>;
  type Fixed = BuiltLens<typeof fixed>;
  type _fixedArgs = Expect<Equal<Parameters<Fixed>[1]["args"], readonly (readonly [bigint, bigint, bigint])[]>>;
  type _fixedResults = Expect<Equal<Awaited<ReturnType<Fixed>>["results"], (readonly [Leg, Leg])[]>>;
  type _missing = Expect<Equal<typeof missing, "a struct the signature or a struct names isn't in .using">>;

  // @ts-expect-error the items are addresses
  await positionOf(client, { args: [1n], contracts: { vault } });
  // @ts-expect-error args is an array of items
  await positionOf(client, { args: owner, contracts: { vault } });
  // @ts-expect-error a slot is missing
  await splitOf(client, { args: [owner], contracts: { vault } });
  // @ts-expect-error positionOf has no slot named source
  await positionOf(client, { args: [owner], contracts: { vault, source: vault } });
  // @ts-expect-error a lens with slots needs contracts
  await sharesOf(client, { args: [owner] });
  // @ts-expect-error Position has no such field
  void one.results[0]?.balance;
  // @ts-expect-error #lenses gives built lenses, which don't compose
  sharesOf.rename({ vault: "source" });
  // @ts-expect-error #lenses gives built lenses, which don't compose
  sharesOf.using({ vault: "source" });
  // @ts-expect-error a source lens is read through #lenses, not called
  await sourceSharesOf(client, { args: [owner], contracts: { vault } });

  const vaults = [vault, owner];
  const page = await vaultOf(client, { args: vaults, contracts: { oracle: vault } });
  const summaries = mapLensResults(vaults, page, {
    key: (item) => {
      type _item = Expect<Equal<typeof item, Address>>;
      return item;
    },
    onSkipped: "omit",
  });
  type Allocation = { adapter: Address; assets: bigint };
  type Summary = { totalAssets: bigint; price: bigint; allocations: readonly Allocation[] };
  type _summaries = Expect<Equal<typeof summaries, Map<Address, Summary>>>;
  const totals = mapLensResults(vaults, page, {
    key: (item) => item,
    value: (item, summary) => [item, summary.totalAssets] as const,
  });
  type _totals = Expect<Equal<typeof totals, Map<Address, readonly [Address, bigint]>>>;
  // @ts-expect-error without value, the map holds the lens's results
  const _strings: Map<Address, string> = mapLensResults(vaults, page, { key: (item) => item });
  // @ts-expect-error the key takes the args' items
  mapLensResults([1n], page, { key: (item: Address) => item });

  type Batch = NonNullable<Parameters<typeof vaultOf>[1]["batch"]>;
  await vaultOf(client, {
    args: vaults,
    contracts: { oracle: vault },
    batch: { gas: { default: { fixed: 1, item: { avg: 1 } }, overrides: { 8453: { fixed: 2, item: { avg: 2 } } } } },
  });
  const plain: Batch = { gas: { fixed: 1, item: { avg: 1 } } };
  void plain;
  // @ts-expect-error batch.gas is one model or one per chain, not both
  const both: Batch = { gas: { fixed: 1, item: { avg: 1 }, default: { fixed: 1, item: { avg: 1 } } } };
  void both;
}

export function definitions() {
  // @ts-expect-error a lens has exactly one public input
  view("pairOf(address a, address b) returns (uint256)");
  // @ts-expect-error a lens returns exactly one value
  view("pairOf(address a) returns (uint256, uint256)");
  // @ts-expect-error a substitution is a contract() value
  view("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })`return ${owner};`;
  // @ts-expect-error a struct has a name and a body
  struct("Leg");
  // @ts-expect-error sharesOf has no slot named token
  sourceSharesOf.rename({ token: "vault" });
  // @ts-expect-error a source lens renames its slots with .rename
  sourceSharesOf.using({ vault: "source" });
  // @ts-expect-error a built lens doesn't compose
  view("doubleOf(address owner) returns (uint256)").using({ sharesOf })`return sharesOf(owner) * 2;`;

  // @ts-expect-error the input is named
  view("countOf(uint256) returns (uint256)");
  // @ts-expect-error a lens input is a type, not an inline tuple
  view("pairOf((uint256 a, uint256 b) pair) returns (uint256)");
  const kept = sourceSharesOf.rename({ vault: undefined });
  type _kept = Expect<Equal<ContractsOf<typeof kept>, { vault: Address }>>;
  const chained = sourceSharesOf.rename({ vault: "source" }).rename({ source: "token" });
  type _chained = Expect<Equal<ContractsOf<typeof chained>, { token: Address }>>;

  const renamed = sourceSharesOf.rename({ vault: "token" });
  const ratio = view("ratioOf(address owner) returns (uint256)").using({
    vault: vaultAbi,
    token: tokenAbi,
    sharesOf: renamed,
  })`
    return sharesOf(owner) / vault.balanceOf(owner);
  `;
  type _renamed = Expect<Equal<ContractsOf<typeof renamed>, { token: Address }>>;
  type _ratio = Expect<Equal<ContractsOf<typeof ratio>, { vault: Address; token: Address }>>;
}

const Wide = struct(`Wide {
  uint256 f0;
  uint256 f1;
  uint256 f2;
  uint256 f3;
  uint256 f4;
  uint256 f5;
  uint256 f6;
  uint256 f7;
  uint256 f8;
  uint256 f9;
  uint256 f10;
  uint256 f11;
  uint256 f12;
  uint256 f13;
  uint256 f14;
  uint256 f15;
  uint256 f16;
  uint256 f17;
  uint256 f18;
  uint256 f19;
  uint256 f20;
  uint256 f21;
}`);
const wideOf = view(`wideOf(
  uint256 x
) returns (
  Wide
)`).using({ Wide })`
  Wide memory wide;
  wide.f21 = x;
  return wide;
`;

export function multiline(wide: Awaited<ReturnType<BuiltLens<typeof wideOf>>>["results"][number]) {
  type _first = Expect<Equal<typeof wide.f0, bigint>>;
  type _last = Expect<Equal<typeof wide.f21, bigint>>;
  type _args = Expect<Equal<Parameters<BuiltLens<typeof wideOf>>[1]["args"], readonly bigint[]>>;
  // @ts-expect-error Wide has 22 fields
  void wide.f22;
}

declare const owner: Address;
