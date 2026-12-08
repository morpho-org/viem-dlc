/** Type checks only, never run: what an author's TypeScript sees before anything is built. */
import { uint256, view } from "@morpho-org/viem-dlc/solidity";
import type { Address, Client } from "viem";

import { tokenAbi, vaultAbi } from "./vault.ts";
import { positionOf, sharesOf, splitOf } from "#lenses";

type Equal<a, b> = (<t>() => t extends a ? 1 : 2) extends <t>() => t extends b ? 1 : 2 ? true : false;
type Expect<_ extends true> = true;

const answer = view("answerOf(uint256 x)", uint256).using({})`return x + 42;`;

export async function reads(client: Client, vault: Address, owner: Address) {
  const one = await positionOf(client, { args: [owner], contracts: { vault }, blockTag: "latest" });
  const split = await splitOf(client, { args: [owner, owner], contracts: { vault, source: vault }, batch: {} });

  type _args = Expect<Equal<Parameters<typeof positionOf>[1]["args"], readonly Address[]>>;
  type _contracts = Expect<Equal<Parameters<typeof positionOf>[1]["contracts"], { vault: Address }>>;
  type _merged = Expect<Equal<Parameters<typeof splitOf>[1]["contracts"], { source: Address; vault: Address }>>;
  type _none = Expect<Equal<Parameters<typeof answer>[1]["contracts"], undefined>>;
  type _results = Expect<Equal<typeof one, { results: { shares: bigint; assets: bigint }[]; skipped: number[] }>>;
  type _split = Expect<Equal<typeof split.results, { shares: bigint; assets: bigint }[]>>;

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
  // @ts-expect-error a lens without slots takes no contracts
  await answer(client, { args: [1n], contracts: { vault } });
  // @ts-expect-error Position has no such field
  one.results[0]?.balance;
}

export function definitions() {
  // @ts-expect-error a lens has exactly one public input
  view("pairOf(address a, address b)", uint256);
  // @ts-expect-error the body is raw Solidity, with no substitutions
  view("sharesOf(address owner)", uint256).using({ vault: vaultAbi })`return ${owner};`;
  // @ts-expect-error sharesOf has no slot named token
  sharesOf.using({ token: "vault" });

  const ratio = view("ratioOf(address owner)", uint256).using({
    vault: vaultAbi,
    token: tokenAbi,
    sharesOf: sharesOf.using({ vault: "token" }),
  })`
    return sharesOf(owner) / vault.balanceOf(owner);
  `;
  type _renamed = Expect<
    Equal<Parameters<ReturnType<typeof sharesOf.using<{ vault: "token" }>>>[1]["contracts"], { token: Address }>
  >;
  type _ratio = Expect<Equal<Parameters<typeof ratio>[1]["contracts"], { vault: Address; token: Address }>>;
}

declare const owner: Address;
