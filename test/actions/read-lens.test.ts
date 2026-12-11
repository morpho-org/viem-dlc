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
import { withLogging } from "../../src/observability.js";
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
  arrayToWire,
  pageToStream,
  resolveArrayFunction,
  wireToArray,
} from "../../src/utils/deployless/codec.inner.js";
import { ethereumChain } from "../helpers/chains.js";
import { wrapDeploylessFactoryCall } from "../helpers/envelope.js";
import { createStubLogger, findDotted } from "../helpers/logger.js";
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

/** Bytes on the wire for an initcode-delivered chunk of `count` items. */
const wireBytesFor = (count: number) =>
  (wrapDeploylessFactoryCall(
    {
      target: { address: ADDRESS, factory: FACTORY, factoryData: FACTORY_DATA },
      targetData: arrayToWire(
        { mode: "static", size: 32 },
        Array.from({ length: count }, (_, i) => pad(addr(i + 1), { size: 32 })),
      ),
    },
    { config: CONFIG },
  ).length -
    2) /
  2;

/** Lets work that is already runnable, timers included, run before the test looks again. */
const nextTask = () => new Promise((resolve) => setTimeout(resolve, 0));

// The stand-in envelope answers an initcode delivery.
const pinnedLens = { ...readLensArgs, ...PINNED, batch: { envelope: "initcode" } } as const;
const served = (...results: bigint[]) => ({ results, skipped: [] });

describe("readLens coalesce", () => {
  it("answers 32 one-item reads issued together with one eth_call at the block they pinned", async () => {
    const { sent, request } = envelope();
    const client = clients.deployless(request);
    const coalesce = createCoalescer();
    const items = Array.from({ length: 32 }, (_, i) => addr(i + 1));

    const pages = await Promise.all(items.map((item) => readLens(client, { ...pinnedLens, args: [item], coalesce })));

    expect(sent).toHaveLength(1);
    expect(sent[0]!.params[1]).toEqual(PINNED);
    expect(pages[31]).toEqual(served(32n));
    expect(pages).toEqual(await Promise.all(items.map((item) => readLens(client, { ...pinnedLens, args: [item] }))));
  });

  it("lets the transport split a wave over its byte budget, every chunk at the pinned block", async () => {
    const { sent, request } = envelope();
    const client = clients.deployless(request, wireBytesFor(8));
    const coalesce = createCoalescer();
    const items = Array.from({ length: 32 }, (_, i) => addr(i + 1));

    const pages = await Promise.all(items.map((item) => readLens(client, { ...pinnedLens, args: [item], coalesce })));

    expect(sent.map(({ items }) => items.length)).toEqual([8, 8, 8, 8]);
    expect(sent.map(({ params }) => params[1])).toEqual([PINNED, PINNED, PINNED, PINNED]);
    expect(pages).toEqual(items.map((item) => served(BigInt(item))));
  });

  it("deals each read its own results and skipped indices, whatever the others asked for", async () => {
    const { sent, request } = envelope({ declined: [2n] });
    const client = clients.deployless(request);
    const coalesce = createCoalescer();
    const read = (...items: number[]) => readLens(client, { ...pinnedLens, args: items.map(addr), coalesce });

    const pages = await Promise.all([read(1, 2), read(), read(3, 1), read(2), read(2, 2, 4)]);

    expect(pages).toEqual([
      { results: [1n], skipped: [1] },
      { results: [], skipped: [] },
      { results: [3n, 1n], skipped: [] },
      { results: [], skipped: [0] },
      { results: [4n], skipped: [0, 1] },
    ]);
    expect(sent.map(({ items }) => items)).toEqual([[1n, 2n, 3n, 1n, 2n, 2n, 2n, 4n]]);
  });

  describe.each(["deployless", "cache"] as const)("over %s, storing nothing", (transport) => {
    it("sends and settles a later wave at the same hash while an earlier wave's eth_call is held", async () => {
      const { sent, request } = envelope({ hold: true });
      const client = clients[transport](request);
      const coalesce = createCoalescer();
      const read = (item: number) => readLens(client, { ...pinnedLens, args: [addr(item)], coalesce });

      const earlier = Promise.all([read(1), read(2)]);
      await vi.waitFor(() => expect(sent).toHaveLength(1));
      const later = Promise.all([read(1), read(3)]);
      await vi.waitFor(() => expect(sent).toHaveLength(2));
      sent[1]!.answer();

      expect(await later).toEqual([served(1n), served(3n)]);
      expect(sent.map(({ items }) => items)).toEqual([
        [1n, 2n],
        [1n, 3n],
      ]);
      sent[0]!.answer();
      expect(await earlier).toEqual([served(1n), served(2n)]);
    });

    it("rejects every read of a wave whose eth_call fails, resends nothing, and leaves a later wave alone", async () => {
      const { sent, request } = envelope({ hold: true });
      const client = clients[transport](request);
      const coalesce = createCoalescer();
      const read = (item: number) => readLens(client, { ...pinnedLens, args: [addr(item)], coalesce });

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
      expect(await later).toEqual([served(1n), served(3n)]);
    });
  });

  it("still serializes reads the cache transport stores: a later wave waits for the earlier one", async () => {
    const { sent, request } = envelope({ hold: true });
    const client = clients.cache(request);
    const coalesce = createCoalescer();
    const read = (item: number) =>
      readLens(client, {
        ...pinnedLens,
        args: [addr(item)],
        cache: { blobKey: "health", ttl: 60_000 },
        coalesce,
      });

    const earlier = Promise.all([read(1), read(2)]);
    await vi.waitFor(() => expect(sent).toHaveLength(1));
    const later = Promise.all([read(3), read(4)]);
    await nextTask();
    await nextTask();
    expect(sent).toHaveLength(1);
    sent[0]!.answer();
    expect(await earlier).toEqual([served(1n), served(2n)]);

    await vi.waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1]!.items).toEqual([3n, 4n]);
    sent[1]!.answer();
    expect(await later).toEqual([served(3n), served(4n)]);
  });

  it.each([
    ["another block hash", { blockHash: keccak256("0x02") }],
    ["the same hash, not required canonical", { requireCanonical: undefined }],
    ["the hash's block by number", { blockHash: undefined, requireCanonical: undefined, blockNumber: 1n }],
    ["a tag", { blockHash: undefined, requireCanonical: undefined, blockTag: "latest" }],
    ["another lens address", { address: OTHER }],
    ["other factory data", { factoryData: "0xdeadbeef" }],
    ["another function of the lens", { functionName: "priceOf" }],
    ["another label", { label: "other" }],
    ["another batch policy", { batch: { envelope: "initcode", gas: { fixed: 21_000, item: { avg: 1_000 } } } }],
    ["a cache policy", { cache: { blobKey: "health", ttl: 60_000 } }],
    ["a state override", { stateOverride: [{ address: OTHER, balance: 1n }] }],
    ["a block override", { blockOverrides: { time: 1n } }],
  ])("keeps a read with %s out of the wave", async (_name, difference) => {
    const { sent, request } = envelope();
    const client = clients.deployless(request);
    const coalesce = createCoalescer();
    const wave = { ...pinnedLens, coalesce };

    await Promise.all([
      readLens(client, { ...wave, args: [addr(1)] }),
      readLens(client, { ...wave, args: [addr(2)] }),
      // The table varies one parameter at a time, across every member of the block union.
      readLens(client, { ...wave, ...difference, args: [addr(3)] } as unknown as typeof wave & { args: [Hex] }),
    ]);

    expect(sent.map(({ items }) => items)).toEqual([[1n, 2n], [3n]]);
  });

  it("keeps apart reads on another client, and reads given another coalescer", async () => {
    const { sent, request } = envelope();
    const [client, otherClient] = [clients.deployless(request), clients.deployless(request)];
    const [coalesce, otherCoalescer] = [createCoalescer(), createCoalescer()];

    await Promise.all([
      readLens(client, { ...pinnedLens, args: [addr(1)], coalesce }),
      readLens(otherClient, { ...pinnedLens, args: [addr(2)], coalesce }),
      readLens(client, { ...pinnedLens, args: [addr(3)], coalesce: otherCoalescer }),
      readLens(client, { ...pinnedLens, args: [addr(4)], coalesce }),
    ]);

    expect(sent.map(({ items }) => items)).toEqual([[1n, 4n], [2n], [3n]]);
  });

  it("marks the request with how many reads it answers, and leaves an uncoalesced request unmarked", async () => {
    const sentPolicy = (requestFn: ReturnType<typeof vi.fn>, nth: number) => {
      const overrides = (requestFn.mock.calls[nth]![0] as { params: readonly unknown[] }).params[2] as Record<
        string,
        { code: Hex }
      >;
      return JSON.parse(fromHex(Object.values(overrides)[0]!.code, "string"));
    };
    const requestFn = vi.fn().mockResolvedValue(pageHex([7n, 8n], []));
    const client = pageClient(requestFn);
    const coalesce = createCoalescer();

    const pages = await Promise.all([
      readLens(client, { ...readLensArgs, args: [addr(1)], coalesce }),
      readLens(client, { ...readLensArgs, args: [addr(2)], coalesce }),
    ]);
    await readLens(client, { ...readLensArgs, args: [addr(1), addr(2)] });

    expect(pages).toEqual([served(7n), served(8n)]);
    expect(requestFn).toHaveBeenCalledTimes(2);
    expect(sentPolicy(requestFn, 0).coalescedCalls).toBe(2);
    expect(sentPolicy(requestFn, 1)).not.toHaveProperty("coalescedCalls");
  });

  it("reports a wave as one wide event, in the logging scope of the read that opened it", async () => {
    const { request } = envelope();
    const client = clients.deployless(request);
    const coalesce = createCoalescer();
    const [opener, joiner] = [createStubLogger(), createStubLogger()];
    const read = (item: number) => readLens(client, { ...pinnedLens, args: [addr(item)], coalesce });

    await Promise.all([
      withLogging(() => read(1), { logger: opener.logger }),
      withLogging(() => read(2), { logger: joiner.logger }),
    ]);

    expect(joiner.events).toEqual([]);
    expect(opener.events).toHaveLength(1);
    expect(findDotted(opener.events[0]!.context, "viem-dlc-deployless", "eth_call.coalesced_calls")).toBe(2);
    expect(findDotted(opener.events[0]!.context, "viem-dlc-deployless", "eth_call.input_elements")).toBe(2);
  });

  it("rejects the wave when the page does not answer every item", async () => {
    const client = pageClient(vi.fn().mockResolvedValue(pageHex([7n], [])));
    const coalesce = createCoalescer();

    const reads = await Promise.allSettled([
      readLens(client, { ...readLensArgs, args: [addr(1)], coalesce }),
      readLens(client, { ...readLensArgs, args: [addr(2)], coalesce }),
    ]);

    for (const read of reads) {
      expect(read).toMatchObject({
        status: "rejected",
        reason: new Error("readLens: the page has 1 results and 0 skipped for 2 items"),
      });
    }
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
