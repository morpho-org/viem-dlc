import { contract, struct, view } from "@morpho-org/viem-dlc/solidity";

import { vaultAbi } from "./vault.ts";

/** The contracts the tests deploy, and the interfaces they implement, which they import. */
export const MockVault = contract("./contracts/MockVault.sol");
export const IVault = contract("./contracts/IVault.sol");
export const MockMarkets = contract("./contracts/MockMarkets.sol");
export const IMarkets = contract("./contracts/IMarkets.sol");
const MetadataLib = contract("./contracts/MetadataLib.sol");

const Position = struct("Position { uint256 shares; uint256 assets; }");

export const sharesOf = view("sharesOf(address owner) returns (uint256)").using({ vault: vaultAbi })`
    return vault.balanceOf(owner);
  `;

export const positionOf = view("positionOf(address owner) returns (Position)").using({
  Position,
  vault: vaultAbi,
  sharesOf,
})`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `;

/** Shares held in the `source` vault, valued at `vault`'s rate. */
export const splitOf = view("splitOf(address owner) returns (Position)").using({
  Position,
  vault: vaultAbi,
  sharesOf: sharesOf.using({ vault: "source" }),
})`
    uint256 shares = sharesOf(owner);
    return Position({ shares: shares, assets: vault.convertToAssets(shares) });
  `;

const Exposure = struct("Exposure { uint256 redeemable; uint256 cap; bool enabled; }");

/** Reads an overloaded method, a tuple and a nested tuple. */
export const exposureOf = view("exposureOf(address owner) returns (Exposure)").using({
  Exposure,
  vault: vaultAbi,
  sharesOf,
})`
    bytes32 id = bytes32(uint256(uint160(owner)));
    return Exposure({
      redeemable: vault.previewRedeem(type(uint256).max, owner),
      cap: vault.config(id).cap,
      enabled: vault.market(id).config.enabled && sharesOf(owner) > 0
    });
  `;

const Key = struct("Key { bytes32 id; address user; }");
const Leg = struct("Leg { address token; uint256 amount; }");
const Balances = struct("Balances { uint256 total; Leg[] legs; }");

/** A struct input, a root array of structs, and a slot typed by a contract. */
export const legsOf = view("legsOf(Key key) returns (Leg[])").using({ Key, Leg, vault: IVault })`
    Leg[] memory legs = new Leg[](2);
    legs[0] = Leg({ token: address(vault), amount: vault.balanceOf(key.user) });
    legs[1] = Leg({ token: key.user, amount: uint256(key.id) });
    return legs;
  `;

/** A struct input, through a child, and a struct holding an array of structs. */
export const balancesOf = view("balancesOf(Key key) returns (Balances)").using({ Key, Leg, Balances, legsOf })`
    Leg[] memory legs = legsOf(key);
    return Balances({ total: legs[0].amount + legs[1].amount, legs: legs });
  `;

/** A vault found per item, typed by its Solidity interface: one call reads many vaults. */
export const adaptersOf = view("adaptersOf(address vault) returns (address[] adapters)").using({})`
    return ${IVault}(vault).adapters();
  `;

/** A setter's selector, from a contract value. */
export const timelockOf = view("timelockOf(address vault) returns (uint256)").using({})`
    return ${IVault}(vault).timelock(${IVault}.submitCap.selector);
  `;

/** A library imported from its file. */
export const nameOf = view("nameOf(address token) returns (string)").using({})`
    return ${MetadataLib}.name(token);
  `;

const Flow = struct("Flow { address from; uint256 amount; }").from(IMarkets);
const Params = struct("Params { address loan; uint256 lltv; }").from(IMarkets);
const Market = struct("Market { bytes32 id; Params[] params; Flow last; }").from(IMarkets);

/** A struct nested in an interface, returned as the interface declares it, with no copy. */
export const marketOf = view("marketOf(bytes32 id) returns (Market)").using({
  Market,
  Params,
  Flow,
  markets: IMarkets,
})`
    return markets.market(id);
  `;

/** A struct declared at file level. */
export const flowOf = view("flowOf(bytes32 id) returns (Flow)").using({ Flow, markets: IMarkets })`
    return markets.flow(id);
  `;
