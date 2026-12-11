import { contract, struct, view } from "@morpho-org/viem-dlc/solidity";

/** The markets the tests deploy, and the interface whose structs the lenses return as they are. */
export const MockMarkets = contract("./contracts/MockMarkets.sol");
export const IMarkets = contract("./contracts/IMarkets.sol");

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
