import type { Abi, AbiFunction, Hex } from "viem";
import {
  createPublicClient,
  custom,
  decodeAbiParameters,
  encodeAbiParameters,
  fromHex,
  keccak256,
  pad,
  parseAbiParameters,
  toHex,
} from "viem";
import { describe, expect, it, vi } from "vitest";

import { type LensClient, mapLensResults, readLens } from "../../src/actions/read-lens.js";
import { MemoryStore } from "../../src/stores/memory.js";
import { cache, createSimpleInvalidation } from "../../src/transports/cache/index.js";
import { deployless } from "../../src/transports/deployless/index.js";
import { ETH_CALL_POLICY_ADDRESS } from "../../src/transports/state-overrides.js";
import { createCoalescer } from "../../src/utils/coalescer.js";
import {
  envelopeConfig,
  FACTORY_BYTECODE_REVERT,
  OK_SENTINEL,
  unwrapDeploylessFactoryCall,
} from "../../src/utils/deployless/codec.envelope.js";
import {
  arrayifiedAbi,
  pageToStream,
  resolveArrayFunction,
  wireToArray,
} from "../../src/utils/deployless/codec.inner.js";
import { ethereumChain } from "../helpers/chains.js";
import { flatGas } from "../helpers/page.js";

const ADDRESS = "0x1111111111111111111111111111111111111111" as const;
const FACTORY = "0x2222222222222222222222222222222222222222" as const;
const FACTORY_DATA = "0xcafebabe" as const;
const OTHER = "0x4444444444444444444444444444444444444444" as const;
const BLOCK_HASH = keccak256("0x01");
const PINNED = { blockHash: BLOCK_HASH, requireCanonical: true } as const;

const lensAbi = [
  {
    type: "function",
    name: "healthOf",
    stateMutability: "view",
    inputs: [{ type: "address" }],
    outputs: [{ type: "uint256" }],
  },
  {
    type: "function",
    name: "priceOf",
    stateMutability: "view",
    inputs: [{ type: "address" }],
    outputs: [{ type: "uint256" }],
  },
] as const satisfies Abi;

const itemAbi = lensAbi[0] as AbiFunction;
const arrayAbi = arrayifiedAbi(itemAbi) as AbiFunction;
const CONFIG = envelopeConfig(resolveArrayFunction(arrayAbi), false);

const addr = (n: number) => pad(toHex(n), { size: 20 });

const readLensArgs = {
  abi: lensAbi,
  functionName: "healthOf",
  address: ADDRESS,
  factory: FACTORY,
  factoryData: FACTORY_DATA,
} as const;

function pageHex(results: readonly bigint[], skipped: readonly number[]): Hex {
  return encodeAbiParameters([{ type: "uint256[]" }, { type: "uint256[]" }], [results, skipped.map(BigInt)]);
}

/**
 * Upstream stand-in for the envelope: asserts the wire form the transport built, then answers
 * with a sentinel-framed page that declines the element at `decline`.
 */
function mockEnvelope(decline: number) {
  return vi.fn().mockImplementation(async (args: { params: readonly unknown[] }) => {
    const data = (args.params[0] as { data: Hex }).data;
    const { target, targetData } = unwrapDeploylessFactoryCall(data);

    expect(target).toEqual({ address: ADDRESS, factory: FACTORY, factoryData: FACTORY_DATA });
    const [, , , , config] = decodeAbiParameters(
      parseAbiParameters("address, bytes, address, bytes, uint256"),
      `0x${data.slice(FACTORY_BYTECODE_REVERT.length)}` as Hex,
    );
    expect(config).toBe(CONFIG);

    const users = wireToArray({ mode: "static", size: 32 }, targetData);
    const results = users.flatMap((u, i) => (i === decline ? [] : [u]));

    const err = new Error("execution reverted") as Error & { data: Hex };
    err.data =
      `${OK_SENTINEL}${pageToStream({ results, skipped: [decline], gas: flatGas(users.length) }).slice(2)}` as Hex;
    throw err;
  });
}

/**
 * A client that answers the page itself, standing in for what the transports do with it: the types
 * accept only clients over `deployless` or `cache`.
 */
const pageClient = (requestFn: ReturnType<typeof vi.fn>) =>
  createPublicClient({ transport: custom({ request: requestFn as never }) }) as unknown as LensClient;

function deploylessClient(requestFn: ReturnType<typeof vi.fn>) {
  return createPublicClient({ chain: ethereumChain(), transport: deployless(custom({ request: requestFn as never })) });
}

describe("readLens", () => {
  it("reads the per-item function through the derived array-shaped fragment", async () => {
    const requestFn = mockEnvelope(1);
    const client = deploylessClient(requestFn);

    const { results, skipped } = await readLens(client, {
      ...readLensArgs,
      args: [addr(1), addr(2), addr(3)],
      // The mock answers an initcode delivery.
      batch: { envelope: "initcode" },
    });

    expect(results).toEqual([1n, 3n]);
    expect(skipped).toEqual([1]);
    // `skipped` is decoded from `uint256[]`, so the numbers are the action's own conversion.
    expect(skipped.map((k) => typeof k)).toEqual(["number"]);
    expect(requestFn).toHaveBeenCalledOnce();
  });

  it("appends the policy entry after the caller's own state overrides", async () => {
    const requestFn = vi.fn().mockResolvedValue(pageHex([7n], []));
    const client = pageClient(requestFn);

    const { results, skipped } = await readLens(client, {
      ...readLensArgs,
      args: [addr(1)],
      stateOverride: [{ address: OTHER, balance: 1n }],
    });

    expect({ results, skipped }).toEqual({ results: [7n], skipped: [] });

    const overrides = (requestFn.mock.calls[0]![0] as { params: readonly unknown[] }).params[2] as Record<
      string,
      { balance?: Hex; code?: Hex }
    >;
    const keys = Object.keys(overrides);
    expect(keys.map((k) => k.toLowerCase())).toEqual([OTHER.toLowerCase(), ETH_CALL_POLICY_ADDRESS.toLowerCase()]);
    expect(overrides[keys[0]!]!.balance).toBe("0x1");
    // The policy carries the fragment the action derived, not the per-item one the caller named.
    expect(JSON.parse(fromHex(overrides[keys[1]!]!.code!, "string")).abi).toEqual(arrayAbi);
  });

  it.each([
    [undefined, { envelope: "override", compress: false }],
    [{ envelope: "initcode" } as const, { envelope: "initcode", compress: false }],
    [{ compress: true }, { envelope: "override", compress: true }],
  ])("delivers by override, uncompressed, unless the caller says otherwise: %j", async (batch, expected) => {
    const requestFn = vi.fn().mockResolvedValue(pageHex([7n], []));

    await readLens(pageClient(requestFn), { ...readLensArgs, args: [addr(1)], batch });

    const overrides = (requestFn.mock.calls[0]![0] as { params: readonly unknown[] }).params[2] as Record<
      string,
      { code?: Hex }
    >;
    const code = Object.entries(overrides).find(
      ([key]) => key.toLowerCase() === ETH_CALL_POLICY_ADDRESS.toLowerCase(),
    )![1].code!;
    expect(JSON.parse(fromHex(code, "string")).batch).toEqual(expected);
  });

  it.each([
    ["a hash that must be canonical", { blockHash: BLOCK_HASH, requireCanonical: true }, PINNED],
    ["a hash", { blockHash: BLOCK_HASH }, { blockHash: BLOCK_HASH }],
    ["a number", { blockNumber: 69420n }, "0x10f2c"],
    ["a tag", { blockTag: "safe" }, "safe"],
    ["nothing", {}, "latest"],
  ] as const)("sends the block it was given through the transport: %s", async (_name, block, sent) => {
    const requestFn = mockEnvelope(1);

    await readLens(deploylessClient(requestFn), {
      ...readLensArgs,
      ...block,
      args: [addr(1), addr(2)],
      batch: { envelope: "initcode" },
    });

    expect((requestFn.mock.calls[0]![0] as { params: readonly unknown[] }).params[1]).toEqual(sent);
  });

  it("returns an empty page for no items without sending anything", async () => {
    const client = deploylessClient(vi.fn());
    const request = vi.spyOn(client, "request");

    expect(await readLens(client, { ...readLensArgs, args: [] })).toEqual({ results: [], skipped: [] });
    expect(request).not.toHaveBeenCalled();
  });

  it("throws when the abi has no function of that name", async () => {
    const client = deploylessClient(vi.fn());

    await expect(
      readLens(client, { ...readLensArgs, functionName: "missing", args: [addr(1)] } as never),
    ).rejects.toThrow(/no function named missing/);
  });

  it("throws when the abi overloads the function name", async () => {
    const overloaded = [
      ...lensAbi,
      {
        type: "function",
        name: "healthOf",
        stateMutability: "view",
        inputs: [{ type: "address" }, { type: "uint256" }],
        outputs: [{ type: "uint256" }],
      },
    ] as const satisfies Abi;
    const client = deploylessClient(vi.fn());

    await expect(readLens(client, { ...readLensArgs, abi: overloaded, args: [addr(1)] } as never)).rejects.toThrow(
      /more than one function named healthOf/,
    );
  });

  it("throws when the named function is not view or pure", async () => {
    const mutable = [
      {
        type: "function",
        name: "healthOf",
        stateMutability: "nonpayable",
        inputs: [{ type: "address" }],
        outputs: [{ type: "uint256" }],
      },
    ] as const satisfies Abi;
    const client = deploylessClient(vi.fn());

    await expect(readLens(client, { ...readLensArgs, abi: mutable, args: [addr(1)] } as never)).rejects.toThrow(
      /healthOf must be view or pure/,
    );
  });
});

/** One `eth_call` the stand-in envelope received. */
type Sent = { params: readonly unknown[]; items: bigint[]; answer: () => void; fail: (error: Error) => void };

/**
 * Upstream stand-in for the envelope: answers each `eth_call` with a page of its items, an item's
 * result being the item itself, skipping those in `declined`. With `hold`, each waits for the test to
 * `answer` or `fail` it.
 */
function envelope({ hold = false, declined = [] }: { hold?: boolean; declined?: readonly bigint[] } = {}) {
  const sent: Sent[] = [];
  const request = (args: { method: string; params: readonly unknown[] }) =>
    new Promise<never>((_, reject) => {
      if (args.method !== "eth_call") throw new Error(`unexpected ${args.method}`);

      const { targetData } = unwrapDeploylessFactoryCall((args.params[0] as { data: Hex }).data);
      const words = wireToArray({ mode: "static", size: 32 }, targetData);
      const items = words.map(BigInt);
      const page = new Error("execution reverted") as Error & { data: Hex };
      page.data = `${OK_SENTINEL}${pageToStream({
        results: words.filter((word) => !declined.includes(BigInt(word))),
        skipped: items.flatMap((item, i) => (declined.includes(item) ? [i] : [])),
        gas: flatGas(items.length),
      }).slice(2)}` as Hex;
      const call = { params: args.params, items, answer: () => reject(page), fail: reject };
      sent.push(call);
      if (!hold) call.answer();
    });
  return { sent, request };
}

type Request = ReturnType<typeof envelope>["request"];

const clients = {
  deployless: (request: Request, batchSize?: number) =>
    createPublicClient({
      chain: ethereumChain(),
      transport: deployless(custom({ request: request as never }), { batchSize }),
    }),
  cache: (request: Request) =>
    createPublicClient({
      chain: ethereumChain(),
      transport: cache(custom({ request: request as never }), [
        { binSize: 10_000, store: new MemoryStore(), invalidationStrategy: createSimpleInvalidation() },
        { maxBlockRange: 100_000 },
        { retryCount: 0, retryDelay: 0, blockTimestamp: false },
        { maxBytes: 8_192 },
        { maxRequestsPerSecond: 1_000, maxBurstRequests: 1_000, maxConcurrentRequests: 1_000 },
      ]),
    }),
};

/** Lets work that is already runnable, timers included, run before the test looks again. */
const nextTask = () => new Promise((resolve) => setTimeout(resolve, 0));

/**
 * The README's recipe: one-item reads pinned to a block, with a coalescer in front of `readLens`.
 * An item the lens declines resolves to `undefined`.
 */
function coalescedReads(client: LensClient, cachePolicy?: { blobKey: string; ttl: number }) {
  const { coalesce } = createCoalescer();
  return async (item: number) => {
    const [result] = await coalesce(BLOCK_HASH, [addr(item)], async (items) => {
      const page = await readLens(client, {
        ...readLensArgs,
        ...PINNED,
        args: items,
        // The stand-in envelope answers an initcode delivery.
        batch: { envelope: "initcode" },
        cache: cachePolicy,
      });
      const served = mapLensResults(items, page, { key: (input) => input, onSkipped: "omit" });
      return items.map((input) => served.get(input));
    });
    return result;
  };
}

describe("readLens behind a coalescer", () => {
  it("answers 32 one-item reads issued together with one eth_call at the block they pinned", async () => {
    const { sent, request } = envelope();
    const read = coalescedReads(clients.deployless(request));
    const items = Array.from({ length: 32 }, (_, i) => i + 1);

    const results = await Promise.all(items.map(read));

    expect(sent).toHaveLength(1);
    expect(sent[0]!.params[1]).toEqual(PINNED);
    expect(results).toEqual(items.map(BigInt));
  });

  it("gives each read its own answer when the lens declines an item, twice if it was asked twice", async () => {
    const { sent, request } = envelope({ declined: [2n] });
    const read = coalescedReads(clients.deployless(request));

    expect(await Promise.all([read(1), read(2), read(3), read(2), read(1)])).toEqual([
      1n,
      undefined,
      3n,
      undefined,
      1n,
    ]);
    expect(sent.map(({ items }) => items)).toEqual([[1n, 2n, 3n, 2n, 1n]]);
  });

  describe.each(["deployless", "cache"] as const)("over %s, storing nothing", (transport) => {
    it("sends and settles a later wave at the same hash while an earlier wave's eth_call is held", async () => {
      const { sent, request } = envelope({ hold: true });
      const read = coalescedReads(clients[transport](request));

      const earlier = Promise.all([read(1), read(2)]);
      await vi.waitFor(() => expect(sent).toHaveLength(1));
      const later = Promise.all([read(1), read(3)]);
      await vi.waitFor(() => expect(sent).toHaveLength(2));
      sent[1]!.answer();

      expect(await later).toEqual([1n, 3n]);
      expect(sent.map(({ items }) => items)).toEqual([
        [1n, 2n],
        [1n, 3n],
      ]);
      sent[0]!.answer();
      expect(await earlier).toEqual([1n, 2n]);
    });

    it("rejects every read of a wave whose eth_call fails, resends nothing, and leaves a later wave alone", async () => {
      const { sent, request } = envelope({ hold: true });
      const read = coalescedReads(clients[transport](request));

      const earlier = Promise.allSettled([read(1), read(2)]);
      await vi.waitFor(() => expect(sent).toHaveLength(1));
      const later = Promise.all([read(1), read(3)]);
      await vi.waitFor(() => expect(sent).toHaveLength(2));
      sent[0]!.fail(new Error("upstream down"));

      const rejected = await earlier;
      expect(rejected.map(({ status }) => status)).toEqual(["rejected", "rejected"]);
      for (const read of rejected) expect(String((read as PromiseRejectedResult).reason)).toContain("upstream down");
      await nextTask();
      expect(sent).toHaveLength(2);
      sent[1]!.answer();
      expect(await later).toEqual([1n, 3n]);
    });
  });

  it("still serializes reads the cache transport stores: a later wave waits for the earlier one", async () => {
    const { sent, request } = envelope({ hold: true });
    const read = coalescedReads(clients.cache(request), { blobKey: "health", ttl: 60_000 });

    const earlier = Promise.all([read(1), read(2)]);
    await vi.waitFor(() => expect(sent).toHaveLength(1));
    const later = Promise.all([read(3), read(4)]);
    await nextTask();
    await nextTask();
    expect(sent).toHaveLength(1);
    sent[0]!.answer();
    expect(await earlier).toEqual([1n, 2n]);

    await vi.waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]!.items).toEqual([3n, 4n]);
    sent[1]!.answer();
    expect(await later).toEqual([3n, 4n]);
  });
});

describe("readLens policy", () => {
  const byChain = { default: { fixed: 1, item: { avg: 2 } }, byChain: { 8453: { fixed: 9, item: { avg: 9 } } } };
  const policyOn = async (chainId: number | undefined, options: Partial<Parameters<typeof readLens>[1]>) => {
    const requestFn = vi.fn().mockResolvedValue(pageHex([10n], []));
    const client = createPublicClient({
      chain: chainId === undefined ? undefined : ethereumChain(chainId),
      transport: custom({ request: requestFn as never }),
    }) as unknown as LensClient;
    await readLens(client, { ...readLensArgs, args: [addr(1)], ...options });
    const overrides = (requestFn.mock.calls[0]![0] as { params: readonly unknown[] }).params[2] as Record<
      string,
      { code?: Hex }
    >;
    const [, entry] = Object.entries(overrides).find(
      ([key]) => key.toLowerCase() === ETH_CALL_POLICY_ADDRESS.toLowerCase(),
    )!;
    return JSON.parse(fromHex(entry.code!, "string"));
  };

  it("passes the policy options it doesn't read itself through", async () => {
    const cache = { blobKey: "health", ttl: 60_000 };
    expect(await policyOn(1, { cache, label: "health" })).toMatchObject({ cache, label: "health" });
  });

  it.each([
    ["the chain's override", 8453, byChain, { fixed: 9, item: { avg: 9 } }],
    ["the default on another chain", 1, byChain, { fixed: 1, item: { avg: 2 } }],
    ["the default with no chain", undefined, byChain, { fixed: 1, item: { avg: 2 } }],
    ["nothing with no default", 1, { byChain: byChain.byChain }, undefined],
    ["a plain model on any chain", 8453, { fixed: 3, item: { avg: 4 } }, { fixed: 3, item: { avg: 4 } }],
  ])("sends %s as batch.gas", async (_, chainId, gas, expected) => {
    expect((await policyOn(chainId, { batch: { gas } })).batch.gas).toEqual(expected);
  });
});

describe("mapLensResults", () => {
  const args = [addr(1), addr(2), addr(3)];
  const page = { results: [10n, 30n], skipped: [1] };

  it("joins the dense results back to their items around the skipped ones, under omit", () => {
    const map = mapLensResults(args, page, {
      key: (input) => input.toLowerCase(),
      value: (input, output) => `${input.slice(-1)}:${output}`,
      onSkipped: "omit",
    });

    expect([...map]).toEqual([
      [addr(1), "1:10"],
      [addr(3), "3:30"],
    ]);
    expect(mapLensResults(args, page, { key: (input) => input, onSkipped: "omit" })).toEqual(
      new Map([
        [addr(1), 10n],
        [addr(3), 30n],
      ]),
    );
  });

  it("throws on any skipped item by default, naming how many", () => {
    expect(() => mapLensResults(args, page, { key: (input) => input })).toThrow(
      "mapLensResults: the lens skipped 1 of 3 items (indices 1)",
    );
  });

  it.each([
    ["fewer args than the page answers", args.slice(0, 2), page],
    ["more args than the page answers", [...args, addr(4)], page],
    ["a skipped index outside args", args, { results: [10n, 30n], skipped: [5] }],
  ])("throws on %s", (_, items, answered) => {
    expect(() => mapLensResults(items, answered, { key: (input) => input, onSkipped: "omit" })).toThrow(
      /^mapLensResults: the page has 2 results and 1 skipped for \d items; pass the args it read$/,
    );
  });
});
