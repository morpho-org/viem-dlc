import { address, array, bool, bytes32, contract, string, struct, uint256, view } from "@morpho-org/viem-dlc/solidity";

import { vaultAbi } from "./vault.ts";

/** The vault the tests deploy, and the interface it implements, which it imports. */
export const MockVault = contract("./contracts/MockVault.sol");
export const IVault = contract("./contracts/IVault.sol");
const MetadataLib = contract("./contracts/MetadataLib.sol");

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

const Key = struct("Key", { id: bytes32, user: address });
const Leg = struct("Leg", { token: address, amount: uint256 });
const Balances = struct("Balances", { total: uint256, legs: array(Leg) });

/** A struct input, a root array of structs, and a slot typed by a contract. */
export const legsOf = view("legsOf(Key key)", array(Leg)).using({ Key, vault: IVault })`
    Leg[] memory legs = new Leg[](2);
    legs[0] = Leg({ token: address(vault), amount: vault.balanceOf(key.user) });
    legs[1] = Leg({ token: key.user, amount: uint256(key.id) });
    return legs;
  `;

/** A struct input, through a child, and a struct holding an array of structs. */
export const balancesOf = view("balancesOf(Key key)", Balances).using({ Key, legsOf })`
    Leg[] memory legs = legsOf(key);
    return Balances({ total: legs[0].amount + legs[1].amount, legs: legs });
  `;

/** A vault found per item, typed by its Solidity interface: one call reads many vaults. */
export const adaptersOf = view("adaptersOf(address vault)", array(address)).using({})`
    return ${IVault}(vault).adapters();
  `;

/** A setter's selector, from the interface the build generates for a JS ABI. */
export const timelockOf = view("timelockOf(address vault)", uint256).using({})`
    return ${IVault}(vault).timelock(${vaultAbi}.submitCap.selector);
  `;

/** A library imported from its file. */
export const nameOf = view("nameOf(address token)", string).using({})`
    return ${MetadataLib}.name(token);
  `;
