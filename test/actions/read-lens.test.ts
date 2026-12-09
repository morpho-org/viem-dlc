import type { Abi, AbiFunction, Hex } from "viem";
import {
  createPublicClient,
  custom,
  decodeAbiParameters,
  encodeAbiParameters,
  fromHex,
  pad,
  parseAbiParameters,
  toHex,
} from "viem";
import { describe, expect, it, vi } from "vitest";

import { type LensClient, mapLensResults, readLens } from "../../src/actions/read-lens.js";
import { deployless } from "../../src/transports/deployless/index.js";
import { ETH_CALL_POLICY_ADDRESS } from "../../src/transports/state-overrides.js";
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

  it("returns an empty page for no items without sending anything", async () => {
    const client = deploylessClient(vi.fn());
    const request = vi.spyOn(client, "request");

    expect(await readLens(client, { ...readLensArgs, args: [] })).toEqual({ results: [], skipped: [] });
    expect(request).not.toHaveBeenCalled();
  });

  it.each([
    ["too few", [addr(1), addr(2)], [7n], [], "answered 2 items with 1 results and skipped []"],
    ["an index out of range", [addr(1), addr(2)], [7n], [5], "answered 2 items with 1 results and skipped [5]"],
    [
      "a duplicate index",
      [addr(1), addr(2), addr(3)],
      [7n],
      [1, 1],
      "answered 3 items with 1 results and skipped [1, 1]",
    ],
  ])("throws on a page whose items are %s", async (_, args, results, skipped, message) => {
    const requestFn = vi.fn().mockResolvedValue(pageHex(results, skipped));
    const client = pageClient(requestFn);

    await expect(readLens(client, { ...readLensArgs, args })).rejects.toThrow(`readLens: healthOf ${message}`);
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

describe("readLens gas", () => {
  const byChain = { default: { fixed: 1, item: { avg: 2 } }, overrides: { 8453: { fixed: 9, item: { avg: 9 } } } };
  const policyGasOn = async (
    chainId: number | undefined,
    gas: NonNullable<Parameters<typeof readLens>[1]["batch"]>["gas"],
  ) => {
    const requestFn = vi.fn().mockResolvedValue(pageHex([10n], []));
    const client = createPublicClient({
      chain: chainId === undefined ? undefined : ethereumChain(chainId),
      transport: custom({ request: requestFn as never }),
    }) as unknown as LensClient;
    await readLens(client, { ...readLensArgs, args: [addr(1)], batch: { gas } });
    const overrides = (requestFn.mock.calls[0]![0] as { params: readonly unknown[] }).params[2] as Record<
      string,
      { code?: Hex }
    >;
    const [, entry] = Object.entries(overrides).find(
      ([key]) => key.toLowerCase() === ETH_CALL_POLICY_ADDRESS.toLowerCase(),
    )!;
    return JSON.parse(fromHex(entry.code!, "string")).batch.gas;
  };

  it.each([
    ["the chain's override", 8453, byChain, { fixed: 9, item: { avg: 9 } }],
    ["the default on another chain", 1, byChain, { fixed: 1, item: { avg: 2 } }],
    ["the default with no chain", undefined, byChain, { fixed: 1, item: { avg: 2 } }],
    ["nothing with no default", 1, { overrides: byChain.overrides }, undefined],
    ["a plain model on any chain", 8453, { fixed: 3, item: { avg: 4 } }, { fixed: 3, item: { avg: 4 } }],
  ])("sends %s", async (_, chainId, gas, expected) => {
    expect(await policyGasOn(chainId, gas)).toEqual(expected);
  });

  it("refuses a gas that is both a model and one per chain", async () => {
    await expect(
      policyGasOn(1, { fixed: 1, item: { avg: 2 }, default: { fixed: 1, item: { avg: 2 } } } as never),
    ).rejects.toThrow(
      "readLens: batch.gas is one gas model ({ fixed, item }) or one per chain ({ default, overrides }), not both",
    );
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
