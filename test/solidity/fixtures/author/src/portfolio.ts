/** A caller with its lens written inline, composing a lens from another module. */
import { mapLensResults } from "@morpho-org/viem-dlc/actions";
import { type LensRegistryClient, view } from "@morpho-org/viem-dlc/solidity";
import type { Address } from "viem";

import "./app.ts";
import { sharesOf } from "./vaults.ts";

export const doubleSharesOf = view("doubleSharesOf(address owner) returns (uint256)").using({ sharesOf })`
    return sharesOf(owner) * 2;
  `;

/** Each owner's shares in `vault`, doubled, by owner. */
export async function doubleShares(client: LensRegistryClient, vault: Address, owners: readonly Address[]) {
  const page = await doubleSharesOf(client, { args: owners, contracts: { vault } });
  return mapLensResults(owners, page, { key: (owner) => owner });
}
