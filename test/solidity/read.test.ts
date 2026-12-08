/** Built lenses executed on Anvil: composition, pagination, rebinding and history. */
import {
  type Address,
  createPublicClient,
  custom,
  decodeAbiParameters,
  defineChain,
  encodeDeployData,
  getAddress,
  getContractAddress,
  type Hex,
  http,
  numberToHex,
  pad,
  parseAbiParameters,
  toHex,
  zeroHash,
} from "viem";
import { foundry } from "viem/chains";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { chainConfig, ethereumFacts } from "../../src/chains/index.js";
import { buildLenses } from "../../src/solidity/build/index.js";
import { DEPLOYMENT_PROXY } from "../../src/solidity/runtime.js";
import { deployless } from "../../src/transports/deployless/index.js";
import { FACTORY_BYTECODE_REVERT } from "../../src/utils/deployless/codec.envelope.js";

import * as lenses from "./fixtures/author/src/lenses.ts";
import { requireAnvil, startAnvil } from "./helpers/anvil.js";

const artifacts = buildLenses(lenses, "test/solidity/.generated/read");
const built = (await import("./.generated/read/index.js")) as typeof lenses;

const anvilChain = defineChain({ ...foundry, ...chainConfig }).extend({ viemDlc: ethereumFacts });
const owner = (i: number) => pad(toHex(i + 1), { size: 20 });
const bob = owner(1000);
const alice = owner(1001);

/** The counterfactual address of `name` bound to `contracts`, in constructor order. */
const lensAddress = (name: keyof typeof artifacts, contracts: readonly Address[]) =>
  getContractAddress({
    opcode: "CREATE2",
    from: DEPLOYMENT_PROXY,
    salt: zeroHash,
    bytecode: encodeDeployData({ ...artifacts[name]!, args: contracts }),
  });

/** An http transport that keeps every `eth_call` it forwards. */
function recording(url: string) {
  const calls: { to?: Address; data: Hex }[] = [];
  const inner = http(url, { retryCount: 0 })({});
  const transport = custom({
    request: (async (args: { method: string; params?: readonly unknown[] }) => {
      if (args.method === "eth_call") calls.push(args.params![0] as { to?: Address; data: Hex });
      return inner.request(args as never);
    }) as never,
  });
  return { transport, calls };
}

it("exports from #lenses at runtime exactly what the source module exports", () => {
  expect(Object.keys(built)).toEqual(Object.keys(lenses));
});

it("throws when a source lens is called", () => {
  expect(() => lenses.positionOf(undefined as never, { args: [bob], contracts: { vault: bob } })).toThrow(
    "positionOf(address owner): this is the source lens, which only describes it. Read it through the built lenses (`#lenses`) that buildLenses emits.",
  );
});

describe.skipIf(!requireAnvil())("built lenses on anvil", () => {
  let anvil: Awaited<ReturnType<typeof startAnvil>>;
  let vaultA: Address;
  let vaultB: Address;
  let before: bigint;

  beforeAll(async () => {
    anvil = await startAnvil();
    vaultA = await anvil.deployVault(2n);
    vaultB = await anvil.deployVault(3n);
    await anvil.write(vaultA, "setBalances", [
      [bob, alice],
      [5n, 11n],
    ]);
    before = await anvil.write(vaultB, "setBalances", [
      [bob, alice],
      [19n, 7n],
    ]);
  }, 60_000);

  afterAll(() => anvil?.stop());

  const deploylessClient = (batchSize?: number) => {
    const { transport, calls } = recording(anvil.url);
    return {
      client: createPublicClient({ chain: anvilChain, transport: deployless(transport, { batchSize }) }),
      calls,
    };
  };

  it("composes two vaults into named structs from one upstream eth_call", async () => {
    const { client, calls } = deploylessClient();

    const { results, skipped } = await built.splitOf(client, {
      args: [bob, alice, bob],
      contracts: { vault: vaultA, source: vaultB },
    });

    // Shares come from `source` and are valued at `vault`'s rate: any other binding changes the numbers.
    expect(results).toEqual([
      { shares: 19n, assets: 38n },
      { shares: 7n, assets: 14n },
      { shares: 19n, assets: 38n },
    ]);
    expect(skipped).toEqual([]);
    expect(calls).toHaveLength(1);
    expect(artifacts.splitOf!.slots).toEqual(["source", "vault"]);
  });

  it("pages many inputs under a small wire cap, ordered, with the exact skipped indices", async () => {
    const vault = await anvil.deployVault(1n);
    const owners = Array.from({ length: 220 }, (_, i) => owner(i));
    await anvil.write(vault, "setBalances", [owners, owners.map((_, i) => BigInt(i * 7 + 1))]);
    await anvil.write(vault, "setBlocked", [owners[1], true]);
    await anvil.write(vault, "setBlocked", [owners[182], true]);
    const cap = 4096;
    const { client, calls } = deploylessClient(cap);

    const { results, skipped } = await built.sharesOf(client, { args: owners, contracts: { vault } });

    expect(skipped).toEqual([1, 182]);
    expect(results).toEqual(owners.flatMap((_, i) => (i === 1 || i === 182 ? [] : [BigInt(i * 7 + 1)])));
    expect(calls.length).toBeGreaterThan(5);
    for (const { to, data } of calls) {
      expect((data.length - 2) / 2).toBeLessThanOrEqual(cap);
      expect(to).toBeUndefined();
      expect(data.startsWith(FACTORY_BYTECODE_REVERT)).toBe(true);
      const [target, , factory] = decodeAbiParameters(
        parseAbiParameters("address, bytes, address, bytes, uint256"),
        `0x${data.slice(FACTORY_BYTECODE_REVERT.length)}`,
      );
      expect([target, factory]).toEqual([lensAddress("sharesOf", [vault]), getAddress(DEPLOYMENT_PROXY)]);
    }
  });

  it("rebinds one compiled lens to other vaults, and reads history for one item and many", async () => {
    const vault1 = await anvil.deployVault(2n);
    const vault2 = await anvil.deployVault(2n);
    await anvil.write(vault1, "setBalances", [[bob], [10n]]);
    const older = await anvil.write(vault2, "setBalances", [[bob], [20n]]);
    await anvil.write(vault1, "setBalances", [[bob], [11n]]);
    await anvil.write(vault2, "setBalances", [
      [bob, alice],
      [21n, 1n],
    ]);
    const { client } = deploylessClient();
    const read = (vault: Address, args: readonly Address[], block: { blockNumber?: bigint }) =>
      built.positionOf(client, { args, contracts: { vault }, ...block });

    expect(await read(vault1, [bob], { blockNumber: older })).toEqual({
      results: [{ shares: 10n, assets: 20n }],
      skipped: [],
    });
    expect((await read(vault1, [bob], {})).results).toEqual([{ shares: 11n, assets: 22n }]);
    expect((await read(vault2, [bob, alice], { blockNumber: older })).results).toEqual([
      { shares: 20n, assets: 40n },
      { shares: 0n, assets: 0n },
    ]);
    expect((await read(vault2, [bob, alice], {})).results).toEqual([
      { shares: 21n, assets: 42n },
      { shares: 1n, assets: 2n },
    ]);

    const [initcode1, initcode2] = [vault1, vault2].map((vault) =>
      encodeDeployData({ ...artifacts.positionOf!, args: [vault] }),
    );
    expect(initcode1!.startsWith(artifacts.positionOf!.bytecode)).toBe(true);
    expect(initcode2!.startsWith(artifacts.positionOf!.bytecode)).toBe(true);
    expect(initcode1).not.toBe(initcode2);
    for (const vault of [vault1, vault2])
      expect(await anvil.getCode(lensAddress("positionOf", [vault]))).toBeUndefined();
    expect(before).toBeLessThan(older);
  });

  it("passes state overrides through", async () => {
    // MockVault keeps `rate` in slot 3.
    const stateOverride = [
      { address: vaultA, stateDiff: [{ slot: numberToHex(3, { size: 32 }), value: numberToHex(10, { size: 32 }) }] },
    ];
    const { client } = deploylessClient();

    const { results } = await built.positionOf(client, { args: [bob], contracts: { vault: vaultA }, stateOverride });

    expect(results).toEqual([{ shares: 5n, assets: 50n }]);
  });

  it("accepts a production-style vault ABI: overloads, tuples and nested tuples", async () => {
    await anvil.write(vaultA, "setConfig", [pad(bob, { size: 32 }), { cap: 1000n, enabled: true, removableAt: 0n }]);
    const { client } = deploylessClient();

    const { results } = await built.exposureOf(client, { args: [bob, alice], contracts: { vault: vaultA } });

    expect(results).toEqual([
      { redeemable: 10n, cap: 1000n, enabled: true },
      { redeemable: 22n, cap: 0n, enabled: false },
    ]);
  });

  it("names a missing contract", async () => {
    const { client } = deploylessClient();

    await expect(built.splitOf(client, { args: [bob], contracts: { vault: vaultA } as never })).rejects.toThrow(
      "splitOf: contracts.source is missing",
    );
  });
});
