/** Type checks only, never run: what an author's TypeScript sees before anything is built. */
import { uint256, view, withContracts } from "@morpho-org/viem-dlc/solidity";
import type { Address, Client } from "viem";

import { type Token, tokenAbi, type Vault, vaultAbi } from "./vault.ts";
import { positionFor, sharesFor, splitFor } from "#lenses";

type Equal<a, b> = (<t>() => t extends a ? 1 : 2) extends <t>() => t extends b ? 1 : 2 ? true : false;
type Expect<_ extends true> = true;

export async function reads(client: Client, vault: Vault, other: Vault, token: Token, owner: Address) {
  const readPosition = positionFor(vault).connect(client);
  const position = await readPosition(owner);
  const batch = await splitFor(vault, other).connect(client).each([owner, owner], { blockTag: "latest" });
  const shares = await sharesFor(vault).connect(client)(owner);

  type _input = Expect<Equal<Parameters<typeof readPosition>[0], Address>>;
  type _output = Expect<Equal<typeof position, { shares: bigint; assets: bigint }>>;
  type _batch = Expect<Equal<typeof batch, { results: { shares: bigint; assets: bigint }[]; skipped: number[] }>>;
  type _scalar = Expect<Equal<typeof shares, bigint>>;

  // @ts-expect-error the input is an address
  await readPosition(1n);
  // @ts-expect-error Position has no such field
  position.balance;
  // @ts-expect-error a token is not a vault
  positionFor(token);
}

export function definitions(vault: Vault) {
  // @ts-expect-error a lens has exactly one public input
  view("pairOf(address a, address b)", uint256);
  // @ts-expect-error the body is raw Solidity, with no substitutions
  view("sharesOf(address owner)", uint256).using({ vault })`return ${vault.address};`;
}

const ratioFor = withContracts(
  vaultAbi,
  tokenAbi,
)(
  (vault, token) => view("ratioOf(address owner)", uint256).using({ vault, token })`
    return vault.balanceOf(owner) / token.balanceOf(owner);
  `,
);

export function contracts(vault: Vault, token: Token) {
  withContracts(
    vaultAbi,
    tokenAbi,
  )((v, t) => {
    type _contracts = Expect<Equal<[typeof v, typeof t], [Vault, Token]>>;
    return ratioFor(v, t);
  });
  ratioFor(vault, token);
  // @ts-expect-error the contracts follow the ABIs, in order
  ratioFor(token, vault);
  // @ts-expect-error one contract per ABI
  ratioFor(vault);
}
