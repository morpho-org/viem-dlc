import type { AbiFunction, Address, RpcStateOverride } from "viem";
import { fromHex, getAddress, keccak256, toHex } from "viem";

import type { BatchOptions } from "../utils/deployless/call.js";
import { omit } from "../utils/omit.js";

export const ETH_CALL_POLICY_ADDRESS: Address = getAddress(`0x${keccak256(toHex("viem-dlc-policy")).slice(26)}`);

const ETH_CALL_POLICY_ADDRESS_LOWER = ETH_CALL_POLICY_ADDRESS.toLowerCase() as Address;

export type EthCallPolicy = {
  /** The array-shaped fragment `arrayifiedAbi` derives: `f(T[]) returns (U[] results, uint256[] skipped)`. */
  abi: AbiFunction;
  batch?: BatchOptions;
  /** Names the lens on the wide event as `eth_call.lens_label`. Not part of cache identity. */
  label?: string;
  /**
   * How many `readLens` calls this request answers, on the wide event as `eth_call.coalesced_calls`.
   * `readLens` sets it when it coalesces. Not part of cache identity.
   */
  coalescedCalls?: number;
  cache?: {
    blobKey: string;
    ttl: number;
    delta?: number;
  };
};

export function extractEthCallPolicy(stateOverride: RpcStateOverride | undefined) {
  if (!stateOverride) return null;

  const entry = stateOverride[ETH_CALL_POLICY_ADDRESS_LOWER] ?? stateOverride[ETH_CALL_POLICY_ADDRESS];
  if (!entry?.code) return null;

  const rest: typeof stateOverride = omit(stateOverride, [ETH_CALL_POLICY_ADDRESS_LOWER, ETH_CALL_POLICY_ADDRESS]);

  return {
    policy: JSON.parse(fromHex(entry.code, "string")) as EthCallPolicy,
    stateOverride: Object.keys(rest).length > 0 ? rest : undefined,
  };
}
