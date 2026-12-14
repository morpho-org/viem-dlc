import { contract, view } from "@morpho-org/viem-dlc/solidity";

/** A contract named by this package's own specifier, which its package.json exports: a publishing build takes it. */
export const PublishedVault = contract("lens-author/contracts/IVault.sol", "IVault");

export const publishedAdaptersOf = view("publishedAdaptersOf(address vault) returns (address[])").using({})`
    return ${PublishedVault}(vault).adapters();
  `;
