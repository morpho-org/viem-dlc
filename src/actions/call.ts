import type { StateOverride } from "viem";
import { toHex } from "viem";

import { ETH_CALL_POLICY_ADDRESS, type EthCallPolicy } from "../transports/state-overrides.js";
import type { BatchOptions } from "../utils/deployless/call.js";

/**
 * Returns a StateOverride entry encoding the `eth_call` policy. Pass it in the `stateOverride`
 * array; `readLens` does so for you.
 *
 * Marks a deployless `eth_call` (`call({ factory, factoryData, to, data, ... })`) over a paginated
 * lens for the `deployless` or `cache` transport: elements are re-packed into chunks, the envelope
 * calls the per-item function once per element and pages, and the pages aggregate back into the
 * shape `abi` declares. With `cache`, element bytes are keyed by
 * `(targetTo, factory, factoryData, selector, element)` and cached individually.
 *
 * Requirements:
 * - Elementwise: each value, and each decline (a per-item revert), depends only on its own element
 *   plus shared chain state, never on other elements, their order or multiplicity, or gas.
 * - The request must not depend on tx envelope fields outside `data` (`from`, `gas`,
 *   `value`, etc.). Those fields are intentionally excluded from cache identity.
 *
 * @param opts.abi The array-shaped fragment from `arrayifiedAbi`, built from the contract's real
 *   ABI: the per-item selector the envelope calls is derived from it.
 * @param opts.batch Optional batching config, see {@link BatchOptions}. What bounds a chunk's bytes
 *   isn't here: the chain states its initcode limit and the transport states the provider's
 *   `batchSize`.
 * @param opts.label Optional name for the lens, stamped on the wide event; see {@link EthCallPolicy}.
 * @param opts.codeHash Optional fingerprint of the lens's code, stamped on the wide event; see
 *   {@link EthCallPolicy}.
 * @param opts.cache Optional cache config. Honored by the `cache` transport only; if omitted,
 *   or when used with `deployless`, `batch` is still honored without caching.
 * @param opts.cache.blobKey Identifies the backing cache blob. Requests with the same
 *   `blobKey` share storage; different `blobKey`s are isolated into different blobs.
 * @param opts.cache.ttl Maximum age (ms) of a cached entry before it is considered stale
 *   and re-fetched.
 * @param opts.cache.delta XFetch early-refresh scale (ms). On each freshness check, the
 *   handler samples `u ~ Uniform(0, 1]` and treats the entry as stale once
 *   `age - delta * ln(u) >= ttl`. Since `ln(u) <= 0`, the effective expiry is always `<= ttl`
 *   but may fire up to several `delta` earlier, with probability rising as `age` approaches
 *   `ttl`. Desynchronizes refreshes across many keys populated together, avoiding stampedes.
 *   Based on the XFetch algorithm from Vattani et al., "Optimal Probabilistic Cache Stampede
 *   Prevention" (2015), assuming constant recompute cost. Defaults to 0 (disabled).
 */
export function policy(opts: EthCallPolicy): StateOverride[number] {
  return {
    address: ETH_CALL_POLICY_ADDRESS,
    code: toHex(JSON.stringify(opts)),
  };
}
