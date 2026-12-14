/** Lenses called through a client's registry, and executed on Anvil: composition, pagination, rebinding and history. */
import {
  type Address,
  createPublicClient,
  custom,
  decodeAbiParameters,
  defineChain,
  encodeAbiParameters,
  encodeDeployData,
  fromHex,
  getAddress,
  getContractAddress,
  type Hex,
  http,
  keccak256,
  numberToHex,
  pad,
  parseAbiParameters,
  toFunctionSelector,
  toHex,
  zeroHash,
} from "viem";
import { foundry } from "viem/chains";
import { afterAll, beforeAll, describe, expect, it, type Mock, vi } from "vitest";

import { type LensClient, mapLensResults } from "../../src/actions/read-lens.js";
import { chainConfig, ethereumFacts } from "../../src/chains/index.js";
import { buildLenses } from "../../src/solidity/build/index.js";
import type { buildNamespace } from "../../src/solidity/build/namespace.js";
import { type LensRegistry, type LensRegistryClient, withLenses } from "../../src/solidity/index.js";
import { lensKey, sourceOf } from "../../src/solidity/lens.js";
import { DETERMINISTIC_DEPLOYMENT_PROXY, lensFromArtifact } from "../../src/solidity/runtime.js";
import { deployless } from "../../src/transports/deployless/index.js";
import { ETH_CALL_POLICY_ADDRESS } from "../../src/transports/state-overrides.js";
import { ENVELOPE_ADDRESS, FACTORY_BYTECODE_REVERT } from "../../src/utils/deployless/codec.envelope.js";

import * as markets from "./fixtures/author/src/markets.ts";
import { doubleSharesOf } from "./fixtures/author/src/portfolio.ts";
import * as vaults from "./fixtures/author/src/vaults.ts";
import { timeOf } from "./fixtures/time.ts";
import { requireAnvil, startAnvil } from "./helpers/anvil.js";
import { AUTHOR_LENS_MODULES, linkAuthorRuntime } from "./helpers/author.js";

/** The fixture's lenses and contracts as this file imports them; the build extracts its own from the same modules. */
const lenses = { ...markets, ...vaults, doubleSharesOf };
linkAuthorRuntime();
const artifacts = (await buildLenses({
  include: AUTHOR_LENS_MODULES,
  outDir: "test/solidity/.generated/read",
})) as ReturnType<typeof buildNamespace<typeof lenses>>;
/** The registry a build writes, imported by URL as an app imports its own. */
const registryAt = async (dir: string): Promise<LensRegistry> =>
  (await import(new URL(`./.generated/${dir}/lenses.js`, import.meta.url).href)).lenses;
const registry = await registryAt("read");
await buildLenses({ include: ["test/solidity/fixtures/time.ts"], outDir: "test/solidity/.generated/time" });
const timeLenses = await registryAt("time");

const anvilChain = defineChain({ ...foundry, ...chainConfig }).extend({ viemDlc: ethereumFacts });
const owner = (i: number) => pad(toHex(i + 1), { size: 20 });
const bob = owner(1000);
const alice = owner(1001);
const position = (shares: bigint, assets: bigint) => ({ shares, assets });

/** The counterfactual address of `name` bound to `contracts`, in constructor order. */
const lensAddress = (name: keyof typeof artifacts, contracts: readonly Address[]) =>
  getContractAddress({
    opcode: "CREATE2",
    from: DETERMINISTIC_DEPLOYMENT_PROXY,
    salt: zeroHash,
    bytecode: encodeDeployData({ ...artifacts[name], args: contracts }),
  });

/** A client over `request` that answers every page with `[5]`, carrying the fixture's lenses. */
const mockClient = (request = pageOf5()) => ({
  request,
  client: createPublicClient({ chain: foundry, transport: custom({ request }) }).extend(
    withLenses(registry),
  ) as unknown as LensRegistryClient,
});
function pageOf5() {
  return vi.fn().mockResolvedValue(encodeAbiParameters([{ type: "uint256[]" }, { type: "uint256[]" }], [[5n], []]));
}

/** The policy the first request to `request` carried in its state overrides. */
const sentPolicy = (request: Mock) => {
  const overrides = (request.mock.calls[0]![0] as { params: readonly unknown[] }).params[2] as Record<
    string,
    { code?: Hex }
  >;
  const [, policy] = Object.entries(overrides).find(
    ([address]) => address.toLowerCase() === ETH_CALL_POLICY_ADDRESS.toLowerCase(),
  )!;
  return JSON.parse(fromHex(policy.code!, "string"));
};

it("writes every exported lens into the registry under its key, and no contract", () => {
  const roots = Object.entries(lenses).flatMap(([name, value]) => {
    const source = sourceOf(value);
    return source ? [[name, lensKey(source)] as const] : [];
  });
  expect(Object.keys(registry).sort()).toEqual(roots.map(([, key]) => key).sort());
  for (const [name, key] of roots) expect(registry[key]).toEqual(artifacts[name as keyof typeof artifacts]);
});

it("still checks the contracts for no items, then sends nothing", async () => {
  const { client, request } = mockClient(vi.fn());

  // @ts-expect-error splitOf needs its source slot
  await expect(lenses.splitOf(client, { args: [], contracts: { vault: bob } })).rejects.toThrow(
    "splitOf: contracts.source is missing",
  );
  expect(await lenses.splitOf(client, { args: [], contracts: { vault: bob, source: alice } })).toEqual({
    results: [],
    skipped: [],
  });
  expect(request).not.toHaveBeenCalled();
  // Never called: the types refuse a client whose transport isn't deployless or cache.
  const plain = createPublicClient({ transport: http("http://127.0.0.1:1") }).extend(withLenses(registry));
  // @ts-expect-error a plain http client doesn't serve a lens read
  expect(typeof (() => lenses.sharesOf(plain, { args: [], contracts: { vault: bob } }))).toBe("function");
});

it("says how to add lenses to a client without any, and names a lens its registry lacks", async () => {
  const key = lensKey(sourceOf(lenses.positionOf)!);
  const bare = createPublicClient({ chain: anvilChain, transport: deployless(custom({ request: vi.fn() })) });

  // @ts-expect-error the client carries no lenses
  await expect(lenses.positionOf(bare, { args: [bob], contracts: { vault: bob } })).rejects.toThrow(
    `positionOf(…)@${key}: this client has no lenses. Extend it with the registry the lens build writes: client.extend(withLenses(lenses))`,
  );
  await expect(
    lenses.positionOf(bare.extend(withLenses(timeLenses)), { args: [bob], contracts: { vault: bob } }),
  ).rejects.toThrow(
    `positionOf(…)@${key} isn't in this client's lenses: run the lens build, or extend the client with withLenses(...)`,
  );
});

it("reads as the artifact itself would: same request, address, label, blob key and policy", async () => {
  const parameters = {
    args: [bob, alice],
    contracts: { vault: bob, source: alice },
    cache: { ttl: 60_000 },
    label: "split",
    batch: { compress: true },
  } as const;
  const direct = pageOf5();
  await lensFromArtifact(artifacts.splitOf)(
    createPublicClient({ chain: foundry, transport: custom({ request: direct }) }) as unknown as LensClient,
    parameters,
  );
  const { client, request } = mockClient();
  await lenses.splitOf(client, parameters);

  expect(request.mock.calls).toEqual(direct.mock.calls);
  const [{ data }] = (request.mock.calls[0]![0] as { params: [{ data: Hex }] }).params;
  expect(data).toContain(lensAddress("splitOf", [alice, bob]).slice(2).toLowerCase());
  const label = `splitOf@${keccak256(artifacts.splitOf.bytecode).slice(2, 10)}`;
  expect(sentPolicy(request)).toMatchObject({
    label: `${label}:split`,
    cache: { ttl: 60_000, blobKey: `${label}/${lensAddress("splitOf", [alice, bob])}` },
  });
});

it("refuses .using on a lens, pointing at .rename", () => {
  // @ts-expect-error a lens renames its slots with .rename
  expect(() => lenses.sharesOf.using({ vault: "source" })).toThrow(
    "sharesOf(address owner) returns (uint256): .using declares what a view reads; rename a lens's slots with .rename({ ... })",
  );
});

it("passes a lens's per-chain batch.gas to readLens, which picks the client chain's", async () => {
  const { client, request } = mockClient();

  await lenses.sharesOf(client, {
    args: [bob],
    contracts: { vault: bob },
    batch: {
      gas: { default: { fixed: 1, item: { avg: 1 } }, byChain: { [foundry.id]: { fixed: 7, item: { avg: 8 } } } },
    },
  });

  expect(sentPolicy(request).batch.gas).toEqual({ fixed: 7, item: { avg: 8 } });
});

it("appends a lens's label to its own", async () => {
  const { client, request } = mockClient();

  await lenses.sharesOf(client, { args: [bob], contracts: { vault: bob }, label: "vault-shares" });

  expect(sentPolicy(request).label).toBe(
    `sharesOf@${keccak256(artifacts.sharesOf.bytecode).slice(2, 10)}:vault-shares`,
  );
});

it("labels a lens with its function and code hash, the same whatever contracts it is bound to", async () => {
  const labels: unknown[] = [];
  for (const vault of [bob, alice]) {
    const { client, request } = mockClient();

    await lenses.sharesOf(client, { args: [bob], contracts: { vault } });

    labels.push(sentPolicy(request).label);
  }

  const label = `sharesOf@${keccak256(artifacts.sharesOf.bytecode).slice(2, 10)}`;
  expect(labels).toEqual([label, label]);
});

it("keys a lens's cache by its own label and address unless the caller names the blob", async () => {
  const policies: { cache: { blobKey: string; ttl: number } }[] = [];
  for (const [vault, cache] of [
    [bob, { ttl: 60_000 }],
    [alice, { ttl: 60_000 }],
    [bob, { ttl: 60_000, blobKey: "shares" }],
  ] as const) {
    const { client, request } = mockClient();

    await lenses.sharesOf(client, { args: [bob], contracts: { vault }, cache, label: "vault-shares" });

    policies.push(sentPolicy(request));
  }

  const label = `sharesOf@${keccak256(artifacts.sharesOf.bytecode).slice(2, 10)}`;
  const [first, second, named] = policies.map((policy) => policy.cache);
  expect(first?.blobKey).toMatch(new RegExp(`^${label}/0x[0-9a-fA-F]{40}$`));
  expect(second?.blobKey).toMatch(new RegExp(`^${label}/0x[0-9a-fA-F]{40}$`));
  expect(first?.blobKey).not.toBe(second?.blobKey);
  expect(named).toEqual({ ttl: 60_000, blobKey: "shares" });
});

describe.skipIf(!requireAnvil())("lenses on anvil", () => {
  let anvil: Awaited<ReturnType<typeof startAnvil>>;
  let vaultA: Address;
  let vaultB: Address;

  beforeAll(async () => {
    anvil = await startAnvil(artifacts.MockVault);
    vaultA = await anvil.deployVault(2n);
    vaultB = await anvil.deployVault(3n);
    await anvil.writeVault(vaultA, "setBalances", [
      [bob, alice],
      [5n, 11n],
    ]);
    await anvil.writeVault(vaultA, "setConfig", [
      pad(bob, { size: 32 }),
      { cap: 1000n, enabled: true, removableAt: 0n },
    ]);
    await anvil.writeVault(vaultA, "setAdapters", [[bob, alice]]);
    await anvil.writeVault(vaultB, "setBalances", [
      [bob, alice],
      [19n, 7n],
    ]);
  }, 60_000);

  afterAll(() => anvil?.stop());

  /** A deployless client over Anvil that keeps every `eth_call` it forwards. */
  const deploylessClient = (batchSize?: number) => {
    const calls: { to?: Address; data: Hex }[] = [];
    const inner = http(anvil.url, { retryCount: 0 })({});
    const transport = custom({
      request: async (args: { method: string; params?: readonly unknown[] }) => {
        if (args.method === "eth_call") calls.push(args.params![0] as { to?: Address; data: Hex });
        return inner.request(args);
      },
    });
    return {
      client: createPublicClient({ chain: anvilChain, transport: deployless(transport, { batchSize }) }).extend(
        withLenses(registry, timeLenses),
      ),
      calls,
    };
  };

  it("composes two vaults into named structs from one upstream eth_call", async () => {
    const { client, calls } = deploylessClient();

    const page = await lenses.splitOf(client, {
      args: [bob, alice, bob],
      contracts: { vault: vaultA, source: vaultB },
    });

    // Shares come from `source` and are valued at `vault`'s rate: any other binding changes the numbers.
    expect(page).toEqual({ results: [position(19n, 38n), position(7n, 14n), position(19n, 38n)], skipped: [] });
    expect(calls).toHaveLength(1);
  });

  it("pages many inputs under a small wire cap, ordered, with the exact skipped indices", async () => {
    const vault = await anvil.deployVault(1n);
    const owners = Array.from({ length: 220 }, (_, i) => owner(i));
    await anvil.writeVault(vault, "setBalances", [owners, owners.map((_, i) => BigInt(i * 7 + 1))]);
    for (const blocked of [1, 182]) await anvil.writeVault(vault, "setBlocked", [owners[blocked], true]);
    // Override chunks carry no envelope code, so a small cap still pages 220 items over 10 calls.
    const cap = 1536;
    const { client, calls } = deploylessClient(cap);

    const page = await lenses.sharesOf(client, { args: owners, contracts: { vault } });

    expect(page).toEqual({
      results: owners.flatMap((_, i) => (i === 1 || i === 182 ? [] : [BigInt(i * 7 + 1)])),
      skipped: [1, 182],
    });
    expect(calls.length).toBeGreaterThan(5);
    // Delivered by override, the default: each chunk calls the envelope where the override puts it.
    for (const { to, data } of calls) {
      const [target, , factory] = decodeAbiParameters(
        parseAbiParameters("address, bytes, address, bytes, uint256"),
        data,
      );
      expect({
        size: (data.length - 2) / 2 <= cap,
        to: to && getAddress(to),
        initcode: data.startsWith(FACTORY_BYTECODE_REVERT),
        target,
        factory,
      }).toEqual({
        size: true,
        to: getAddress(ENVELOPE_ADDRESS),
        initcode: false,
        target: lensAddress("sharesOf", [vault]),
        factory: getAddress(DETERMINISTIC_DEPLOYMENT_PROXY),
      });
    }
  });

  it("rebinds one compiled lens to other vaults, and reads history for one item and many", async () => {
    const [vault1, vault2] = [await anvil.deployVault(2n), await anvil.deployVault(2n)];
    await anvil.writeVault(vault1, "setBalances", [[bob], [10n]]);
    const older = await anvil.writeVault(vault2, "setBalances", [[bob], [20n]]);
    await anvil.writeVault(vault1, "setBalances", [[bob], [11n]]);
    await anvil.writeVault(vault2, "setBalances", [
      [bob, alice],
      [21n, 1n],
    ]);
    const { client } = deploylessClient();
    const read = (vault: Address, args: readonly Address[], blockNumber?: bigint) =>
      lenses.positionOf(client, { args, contracts: { vault }, blockNumber });

    expect(
      await Promise.all([
        read(vault1, [bob], older),
        read(vault1, [bob]),
        read(vault2, [bob, alice], older),
        read(vault2, [bob, alice]),
      ]),
    ).toEqual([
      { results: [position(10n, 20n)], skipped: [] },
      { results: [position(11n, 22n)], skipped: [] },
      { results: [position(20n, 40n), position(0n, 0n)], skipped: [] },
      { results: [position(21n, 42n), position(1n, 2n)], skipped: [] },
    ]);
    const initcodes = [vault1, vault2].map((vault) => encodeDeployData({ ...artifacts.positionOf!, args: [vault] }));
    expect(initcodes.map((initcode) => initcode.startsWith(artifacts.positionOf.bytecode))).toEqual([true, true]);
    expect(initcodes[0]).not.toBe(initcodes[1]);
    for (const vault of [vault1, vault2])
      expect(await anvil.getCode(lensAddress("positionOf", [vault]))).toBeUndefined();
  });

  it("reads the block a hash names, and fails for a hash no block has when it must be canonical", async () => {
    const vault = await anvil.deployVault(2n);
    const older = await anvil.writeVault(vault, "setBalances", [[bob], [10n]]);
    await anvil.writeVault(vault, "setBalances", [[bob], [11n]]);
    const { client } = deploylessClient();
    const { hash } = await client.getBlock({ blockNumber: older });
    const read = (blockHash: Hex) =>
      lenses.positionOf(client, { args: [bob], contracts: { vault }, blockHash, requireCanonical: true });

    expect(await read(hash)).toEqual({ results: [position(10n, 20n)], skipped: [] });
    await expect(read(keccak256(hash))).rejects.toThrow();
    // Never called: the types take one way of naming the block, as viem's call does.
    const named = { args: [bob], contracts: { vault } };
    // @ts-expect-error a block hash excludes a block number
    expect(typeof (() => lenses.positionOf(client, { ...named, blockHash: hash, blockNumber: older }))).toBe(
      "function",
    );
    // @ts-expect-error requireCanonical needs a block hash
    expect(typeof (() => lenses.positionOf(client, { ...named, requireCanonical: true }))).toBe("function");
  });

  it("reads overloads, tuples and nested tuples of a production-style ABI, and applies state overrides", async () => {
    const { client } = deploylessClient();
    // MockVault keeps `rate` in slot 3.
    const stateOverride = [
      { address: vaultA, stateDiff: [{ slot: numberToHex(3, { size: 32 }), value: numberToHex(10, { size: 32 }) }] },
    ];

    expect(await lenses.exposureOf(client, { args: [bob, alice], contracts: { vault: vaultA } })).toEqual({
      results: [
        { redeemable: 10n, cap: 1000n, enabled: true },
        { redeemable: 22n, cap: 0n, enabled: false },
      ],
      skipped: [],
    });
    expect(await lenses.positionOf(client, { args: [bob], contracts: { vault: vaultA }, stateOverride })).toEqual({
      results: [position(5n, 50n)],
      skipped: [],
    });
  });

  it("takes struct items and returns structs holding arrays of structs", async () => {
    const { client, calls } = deploylessClient();
    const keys = [
      { id: pad("0x07", { size: 32 }), user: bob },
      { id: pad("0x02", { size: 32 }), user: alice },
    ];
    const legs = [
      [
        { token: getAddress(vaultA), amount: 5n },
        { token: getAddress(bob), amount: 7n },
      ],
      [
        { token: getAddress(vaultA), amount: 11n },
        { token: getAddress(alice), amount: 2n },
      ],
    ];

    expect(await lenses.balancesOf(client, { args: keys, contracts: { vault: vaultA } })).toEqual({
      results: [
        { total: 12n, legs: legs[0] },
        { total: 13n, legs: legs[1] },
      ],
      skipped: [],
    });
    expect(await lenses.legsOf(client, { args: keys, contracts: { vault: vaultA } })).toEqual({
      results: legs,
      skipped: [],
    });
    expect(calls).toHaveLength(2);
  });

  it("reads a contract found per item, a library, and a selector, in one eth_call each", async () => {
    await anvil.writeVault(vaultB, "setAdapters", [[alice]]);
    const { client, calls } = deploylessClient();
    const selector = BigInt(toFunctionSelector("submitCap(uint256)"));

    expect(
      await Promise.all([
        lenses.adaptersOf(client, { args: [vaultA, vaultB] }),
        lenses.nameOf(client, { args: [vaultA, bob] }),
        lenses.timelockOf(client, { args: [vaultA] }),
      ]),
    ).toEqual([
      { results: [[getAddress(bob), getAddress(alice)], [getAddress(alice)]], skipped: [] },
      { results: ["Mock Vault", ""], skipped: [] },
      { results: [selector], skipped: [] },
    ]);
    expect(calls).toHaveLength(3);
  });

  it("reads each vault's adapters and prices, one vault reverting, in one eth_call, and maps them by vault", async () => {
    const [oracle, a1, a2, a3] = [
      await anvil.deploy(artifacts.MockOracle),
      await anvil.deploy(artifacts.MockAdapter, [100n]),
      await anvil.deploy(artifacts.MockAdapter, [250n]),
      await anvil.deploy(artifacts.MockAdapter, [40n]),
    ];
    const [two, one, broken] = [await anvil.deployVault(1n), await anvil.deployVault(1n), await anvil.deployVault(1n)];
    await anvil.writeVault(two, "setAdapters", [[a1, a2]]);
    await anvil.writeVault(one, "setAdapters", [[a3]]);
    // An adapter with no code: realAssets() reverts, so the vault is declined.
    await anvil.writeVault(broken, "setAdapters", [[a1, bob]]);
    const { client, calls } = deploylessClient();
    const price = (vault: Address) => BigInt(Number.parseInt(vault.slice(-2), 16) + 1);

    expect(await lenses.vaultOf(client, { args: [two, broken, one], contracts: { oracle } })).toEqual({
      results: [
        {
          totalAssets: 350n,
          price: price(two),
          allocations: [
            { adapter: getAddress(a1), assets: 100n },
            { adapter: getAddress(a2), assets: 250n },
          ],
        },
        { totalAssets: 40n, price: price(one), allocations: [{ adapter: getAddress(a3), assets: 40n }] },
      ],
      skipped: [1],
    });
    expect(calls).toHaveLength(1);

    const vaults = [two, broken, one];
    const byVault = mapLensResults(vaults, await lenses.vaultOf(client, { args: vaults, contracts: { oracle } }), {
      key: (vault) => vault,
      onSkipped: "omit",
    });
    expect([...byVault].map(([vault, summary]) => [vault, summary.totalAssets])).toEqual([
      [two, 350n],
      [one, 40n],
    ]);
    expect(calls).toHaveLength(2);
  });

  it("emits contracts whose deployed bytecode runs where setCode puts it", async () => {
    const at = owner(5000);
    await anvil.setCode(at, artifacts.MockVault.deployedBytecode);
    const client = createPublicClient({ chain: anvilChain, transport: http(anvil.url) });

    expect(await client.readContract({ address: at, abi: artifacts.MockVault.abi, functionName: "name" })).toBe(
      "Mock Vault",
    );
  });

  it("returns structs as the contract's file declares them, nested in an interface or at file level", async () => {
    const markets = getAddress(await anvil.deploy(artifacts.MockMarkets));
    const { client } = deploylessClient();
    const id = pad("0x07", { size: 32 });
    const flow = { from: markets, amount: 21n };

    expect(
      await Promise.all([
        lenses.marketOf(client, { args: [id], contracts: { markets } }),
        lenses.flowOf(client, { args: [id], contracts: { markets } }),
      ]),
    ).toEqual([
      {
        results: [
          {
            id,
            params: [
              { loan: markets, lltv: 8n * 10n ** 17n },
              { loan: getAddress(pad("0x07", { size: 20 })), lltv: 7n },
            ],
            last: flow,
          },
        ],
        skipped: [],
      },
      { results: [{ from: markets, amount: 14n }], skipped: [] },
    ]);
  });

  it("applies block overrides to what the body reads", async () => {
    const { client } = deploylessClient();

    expect(await timeOf(client, { args: [1n, 2n], blockOverrides: { time: 1_000n } })).toEqual({
      results: [1_001n, 1_002n],
      skipped: [],
    });
  });

  it("names a missing contract", async () => {
    const { client } = deploylessClient();

    // @ts-expect-error splitOf needs its source slot
    await expect(lenses.splitOf(client, { args: [bob], contracts: { vault: vaultA } })).rejects.toThrow(
      "splitOf: contracts.source is missing",
    );
  });
});
