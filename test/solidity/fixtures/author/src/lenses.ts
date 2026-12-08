import { bool, struct, uint256, view, withContracts } from "@morpho-org/viem-dlc/solidity";

import { vaultAbi } from "./vault.ts";

const withVault = withContracts(vaultAbi);

export const Position = struct("Position", { shares: uint256, assets: uint256 });

export const sharesFor = withVault(
  (vault) => view("sharesOf(address owner)", uint256).using({ vault })`
    return vault.balanceOf(owner);
  `,
);

export const positionFor = withVault(
  (vault) => view("positionOf(address owner)", Position).using({ vault, sharesOf: sharesFor(vault) })`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `,
);

/** Shares held in one vault, valued at another's rate. */
export const splitFor = withContracts(
  vaultAbi,
  vaultAbi,
)(
  (vault, sharesVault) => view("splitOf(address owner)", Position).using({ vault, sharesOf: sharesFor(sharesVault) })`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `,
);

export const Exposure = struct("Exposure", { redeemable: uint256, cap: uint256, enabled: bool });

/** Reads an overloaded method, a tuple and a nested tuple. */
export const exposureFor = withVault(
  (vault) => view("exposureOf(address owner)", Exposure).using({ vault, sharesOf: sharesFor(vault) })`
    bytes32 id = bytes32(uint256(uint160(owner)));
    return Exposure({
      redeemable: vault.previewRedeem(type(uint256).max, owner),
      cap: vault.config(id).cap,
      enabled: vault.market(id).config.enabled && sharesOf(owner) > 0
    });
  `,
);
