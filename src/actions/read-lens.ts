import type {
  Abi,
  AbiFunction,
  AbiParameter,
  Address,
  BlockTag,
  CallParameters,
  Client,
  ContractFunctionArgs,
  ContractFunctionName,
  ContractFunctionReturnType,
  Hex,
  StateOverride,
} from "viem";
import { decodeFunctionResult, encodeFunctionData } from "viem";
import { call } from "viem/actions";

import type { cacheTransportKey } from "../transports/cache/schema.js";
import type { deploylessTransportKey } from "../transports/deployless/index.js";
import type { EthCallPolicy } from "../transports/state-overrides.js";
import type { BatchOptions } from "../utils/deployless/call.js";
import { arrayifiedAbi } from "../utils/deployless/codec.inner.js";
import type { LensGas } from "../utils/deployless/sizing.js";

import { policy } from "./call.js";

type ViewMutability = "pure" | "view";

/**
 * How `readLens` delivers chunks unless told otherwise: by state override, so a chunk is bounded by the
 * request size rather than EIP-3860's initcode cap, falling back to initcode where a provider ignores
 * overrides; uncompressed.
 */
const DEFAULT_BATCH = { envelope: "override", compress: false } as const;

/** A client whose transport is viem-dlc's `deployless` or `cache`: only those serve a lens read. */
export type LensClient = Client & {
  transport: { type: typeof deploylessTransportKey | typeof cacheTransportKey };
};

/** Names of the `view`/`pure` functions in `abi` taking one parameter and returning one value. */
export type LensFunctionName<abi extends Abi> = ContractFunctionName<abi, ViewMutability> &
  (Abi extends abi
    ? string
    : Extract<
        abi[number],
        {
          type: "function";
          stateMutability: ViewMutability;
          inputs: readonly [AbiParameter];
          outputs: readonly [AbiParameter];
        }
      >["name"]);

type ItemInput<abi extends Abi, functionName extends LensFunctionName<abi>> =
  ContractFunctionArgs<abi, ViewMutability, functionName> extends readonly [infer input, ...unknown[]]
    ? input
    : unknown;

/** One gas model per chain id, and the default for every other chain. */
export type LensGasByChain = {
  default?: LensGas;
  overrides?: Readonly<Record<number, LensGas>>;
  fixed?: never;
  item?: never;
};

/** `readLens`'s `batch`: its `gas` is one model, or one per chain, chosen by `client.chain.id`. */
export type LensBatchOptions = Omit<BatchOptions, "gas"> & {
  gas?: (LensGas & { default?: never; overrides?: never }) | LensGasByChain;
};

/** A lens's answer: what `readLens` and every `#lenses` action return. */
export type LensPage<result> = { results: readonly result[]; skipped: readonly number[] };

export type MapLensResultsOptions<item, result, mapKey, mapValue> = {
  key: (item: item) => mapKey;
  /** The map's value for an item and its result; the result itself when omitted. */
  value?: (item: item, result: result) => mapValue;
  /**
   * `throw` (default): any skipped item fails, naming how many. `omit`: skipped items are left out of
   * the map, so a missing key means the lens declined it, or gas or size did: it doesn't prove the
   * item's read reverts.
   */
  onSkipped?: "throw" | "omit";
};

export type ReadLensParameters<abi extends Abi, functionName extends LensFunctionName<abi>> = Pick<
  EthCallPolicy,
  "cache"
> & {
  batch?: LensBatchOptions;
  abi: abi;
  /** The per-item function: one parameter in, one value out. */
  functionName: functionName;
  /** One entry per element; each becomes its own per-item call. */
  args: readonly ItemInput<abi, functionName>[];
  /** The lens's counterfactual address: what `factory` deploys when called with `factoryData`. */
  address: Address;
  factory: Address;
  factoryData: Hex;
  blockNumber?: bigint;
  blockTag?: BlockTag;
  /** Appended to the `policy` entry the action adds. */
  stateOverride?: StateOverride;
  /** Block fields to override for the call, such as `time` or `number`. */
  blockOverrides?: CallParameters["blockOverrides"];
};

export type ReadLensReturnType<abi extends Abi, functionName extends LensFunctionName<abi>> = {
  /** In input order, dense: one per element not in `skipped`. */
  results: ContractFunctionReturnType<abi, ViewMutability, functionName>[];
  /**
   * Ascending indices into `args` no chunk could serve: declined by the lens, declined for size, or
   * unresolved by gas.
   */
  skipped: number[];
};

/** The gas model `batch.gas` gives on `chainId`. */
function gasFor(gas: LensBatchOptions["gas"], chainId: number | undefined): LensGas | undefined {
  if (gas === undefined) return undefined;
  if (gas.fixed === undefined) return (chainId === undefined ? undefined : gas.overrides?.[chainId]) ?? gas.default;
  if ("default" in gas || "overrides" in gas)
    throw new Error(
      "readLens: batch.gas is one gas model ({ fixed, item }) or one per chain ({ default, overrides }), not both",
    );
  return gas;
}

/**
 * Reads a paginated lens: calls `functionName` once per element of `args` through the `deployless`
 * or `cache` transport, which packs the elements into chunks, pages, retries what gas could not
 * resolve, and aggregates. The array-shaped fragment the wire carries ({@link arrayifiedAbi}) is
 * derived from `abi`, so the per-item selector is the compiler's.
 *
 * A partial result is a successful response — check `skipped` if you need every element.
 */
export function readLens<const abi extends Abi, functionName extends LensFunctionName<abi>>(
  client: LensClient,
  parameters: ReadLensParameters<abi, functionName>,
): Promise<ReadLensReturnType<abi, functionName>>;
export async function readLens(
  client: LensClient,
  {
    abi,
    functionName,
    args,
    address,
    factory,
    factoryData,
    blockNumber,
    blockTag,
    stateOverride,
    blockOverrides,
    batch,
    cache,
  }: ReadLensParameters<Abi, string>,
): Promise<ReadLensReturnType<Abi, string>> {
  const candidates = abi.filter((f): f is AbiFunction => f.type === "function" && f.name === functionName);
  if (candidates.length !== 1) {
    throw new Error(
      `readLens: ${candidates.length === 0 ? "no" : "more than one"} function named ${functionName} in the lens abi`,
    );
  }
  if (args.length === 0) return { results: [], skipped: [] };
  const gas = gasFor(batch?.gas, client.chain?.id);
  const fragment = arrayifiedAbi(candidates[0]!);
  const paginated: readonly [typeof fragment] = [fragment];
  const block: { blockNumber: bigint } | { blockTag?: BlockTag } =
    blockNumber !== undefined ? { blockNumber } : { blockTag };

  const { data } = await call(client, {
    to: address,
    factory,
    factoryData,
    data: encodeFunctionData({ abi: paginated, functionName, args: [args] }),
    stateOverride: [
      ...(stateOverride ?? []),
      policy({ abi: fragment, batch: { ...DEFAULT_BATCH, ...batch, gas }, cache }),
    ],
    blockOverrides,
    ...block,
  });
  if (data === undefined) throw new Error("readLens: empty response");

  const page = decodeFunctionResult({ abi: paginated, functionName, data });
  if (!Array.isArray(page) || page.length !== 2 || !Array.isArray(page[0]) || !Array.isArray(page[1])) {
    throw new Error("readLens: response is not a (results, skipped) page");
  }
  const results = [...page[0]];
  const skipped = page[1].map(Number);
  // Every item is a result or skipped, once.
  if (
    results.length + skipped.length !== args.length ||
    new Set(skipped).size !== skipped.length ||
    skipped.some((i) => !Number.isInteger(i) || i < 0 || i >= args.length)
  )
    throw new Error(
      `readLens: ${functionName} answered ${args.length} items with ${results.length} results and skipped [${skipped.join(", ")}]`,
    );
  return { results, skipped };
}

/**
 * Rejoins a lens page (`{ results, skipped }` from `readLens` or a `#lenses` action) to the `args` it
 * read, as a `Map` from `key(item)` to `value(item, result)`, or to the result itself.
 */
export function mapLensResults<item, result, mapKey>(
  args: readonly item[],
  page: LensPage<result>,
  options: MapLensResultsOptions<item, result, mapKey, never> & { value?: undefined },
): Map<mapKey, result>;
export function mapLensResults<item, result, mapKey, mapValue>(
  args: readonly item[],
  page: LensPage<result>,
  options: MapLensResultsOptions<item, result, mapKey, mapValue> & { value: (item: item, result: result) => mapValue },
): Map<mapKey, mapValue>;
export function mapLensResults<item, result, mapKey, mapValue>(
  args: readonly item[],
  { results, skipped }: LensPage<result>,
  { key, value, onSkipped = "throw" }: MapLensResultsOptions<item, result, mapKey, mapValue>,
): Map<mapKey, mapValue | result> {
  const mismatch = new Error(
    `mapLensResults: the page has ${results.length} results and ${skipped.length} skipped for ${args.length} items; pass the args it read`,
  );
  if (results.length + skipped.length !== args.length) throw mismatch;
  if (onSkipped === "throw" && skipped.length > 0)
    throw new Error(
      `mapLensResults: the lens skipped ${skipped.length} of ${args.length} items (indices ${skipped.join(", ")})`,
    );
  const skippedIndices = new Set(skipped);
  const remaining = results.values();
  const byKey = new Map<mapKey, mapValue | result>();
  for (const [i, item] of args.entries()) {
    if (skippedIndices.has(i)) continue;
    const next = remaining.next();
    if (next.done) throw mismatch;
    byKey.set(key(item), value ? value(item, next.value) : next.value);
  }
  return byKey;
}
