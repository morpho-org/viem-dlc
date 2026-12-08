import { bool, struct, uint256, view } from "@morpho-org/viem-dlc/solidity";

import { vaultAbi } from "./vault.ts";

const Position = struct("Position", { shares: uint256, assets: uint256 });

export const sharesOf = view("sharesOf(address owner)", uint256).using({ vault: vaultAbi })`
    return vault.balanceOf(owner);
  `;

export const positionOf = view("positionOf(address owner)", Position).using({ vault: vaultAbi, sharesOf })`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `;

/** Shares held in the `source` vault, valued at `vault`'s rate. */
export const splitOf = view("splitOf(address owner)", Position).using({
  vault: vaultAbi,
  source: vaultAbi,
  sharesOf: sharesOf.using({ vault: "source" }),
})`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `;

const Exposure = struct("Exposure", { redeemable: uint256, cap: uint256, enabled: bool });

/** Reads an overloaded method, a tuple and a nested tuple. */
export const exposureOf = view("exposureOf(address owner)", Exposure).using({ vault: vaultAbi, sharesOf })`
    bytes32 id = bytes32(uint256(uint160(owner)));
    return Exposure({
      redeemable: vault.previewRedeem(type(uint256).max, owner),
      cap: vault.config(id).cap,
      enabled: vault.market(id).config.enabled && sharesOf(owner) > 0
    });
  `;
