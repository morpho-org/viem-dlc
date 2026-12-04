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
import { uint256, view } from "../../src/solidity/index.js";
import { DEPLOYMENT_PROXY } from "../../src/solidity/runtime.js";
import { deployless } from "../../src/transports/deployless/index.js";
import { FACTORY_BYTECODE_REVERT } from "../../src/utils/deployless/codec.envelope.js";

import { exposureFor, positionFor, sharesFor, splitFor } from "./fixtures/author/src/lenses.ts";
import { type Vault, vaultAbi } from "./fixtures/author/src/vault.ts";
import { requireAnvil, startAnvil } from "./helpers/anvil.js";

const OUT = "test/solidity/.generated/read";

/** Reads `sharesVault`'s shares for the vault at slot 2, skipping slot 1: constructor order is slot order. */
const gapFor = (vault: Vault, _unused: Vault, sharesVault: Vault) =>
  view("gapOf(address owner)", uint256).using({ sharesVault, vault })`
    return vault.convertToAssets(sharesVault.balanceOf(owner));
  `;

const artifacts = buildLenses(
  {
    sharesFor: { define: sharesFor, abis: [vaultAbi] },
    positionFor: { define: positionFor, abis: [vaultAbi] },
    splitFor: { define: splitFor, abis: [vaultAbi, vaultAbi] },
    exposureFor: { define: exposureFor, abis: [vaultAbi] },
    gapFor: { define: gapFor, abis: [vaultAbi, vaultAbi, vaultAbi] },
  },
  OUT,
);
const built = (await import("./.generated/read/index.js")) as typeof import("./fixtures/author/src/lenses.ts") & {
  gapFor: typeof gapFor;
};

const anvilChain = defineChain({ ...foundry, ...chainConfig }).extend({ viemDlc: ethereumFacts });
const owner = (i: number) => pad(toHex(i + 1), { size: 20 });
const bob = owner(1000);
const alice = owner(1001);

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

describe.skipIf(!requireAnvil())("built lenses on anvil", () => {
  let anvil: Awaited<ReturnType<typeof startAnvil>>;
  let vaultA: Vault;
  let vaultB: Vault;
  let before: bigint;

  beforeAll(async () => {
    anvil = await startAnvil();
    vaultA = { address: await anvil.deployVault(2n), abi: vaultAbi };
    vaultB = { address: await anvil.deployVault(3n), abi: vaultAbi };
    await anvil.write(vaultA.address, "setBalances", [
      [bob, alice],
      [5n, 11n],
    ]);
    before = await anvil.write(vaultB.address, "setBalances", [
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
    const read = built.splitFor(vaultA, vaultB).connect(client);

    const { results, skipped } = await read.each([bob, alice, bob]);

    // Shares come from B and are valued at A's rate: any other capture changes the numbers.
    expect(results).toEqual([
      { shares: 19n, assets: 38n },
      { shares: 7n, assets: 14n },
      { shares: 19n, assets: 38n },
    ]);
    expect(skipped).toEqual([]);
    expect(calls).toHaveLength(1);
    expect(await read(alice)).toEqual({ shares: 7n, assets: 14n });
  });

  it("binds constructor arguments in slot order, skipping unused arguments", async () => {
    const read = built.gapFor(vaultA, { address: bob, abi: vaultAbi }, vaultB).connect(anvil.client);

    expect(artifacts.gapFor!.slots).toEqual([0, 2]);
    expect(await read(bob)).toBe(19n * 2n);
  });

  it("pages many inputs under a small wire cap, ordered, with the exact skipped indices", async () => {
    const vault: Vault = { address: await anvil.deployVault(1n), abi: vaultAbi };
    const owners = Array.from({ length: 220 }, (_, i) => owner(i));
    await anvil.write(vault.address, "setBalances", [owners, owners.map((_, i) => BigInt(i * 7 + 1))]);
    await anvil.write(vault.address, "setBlocked", [owners[1], true]);
    await anvil.write(vault.address, "setBlocked", [owners[182], true]);
    const cap = 4096;
    const { client, calls } = deploylessClient(cap);

    const { results, skipped } = await built.sharesFor(vault).connect(client).each(owners);

    expect(skipped).toEqual([1, 182]);
    expect(results).toEqual(owners.flatMap((_, i) => (i === 1 || i === 182 ? [] : [BigInt(i * 7 + 1)])));
    expect(calls.length).toBeGreaterThan(5);
    const initcode = encodeDeployData({ ...artifacts.sharesFor!, args: [vault.address] });
    const lens = getContractAddress({ opcode: "CREATE2", from: DEPLOYMENT_PROXY, salt: zeroHash, bytecode: initcode });
    for (const { to, data } of calls) {
      expect((data.length - 2) / 2).toBeLessThanOrEqual(cap);
      expect(to).toBeUndefined();
      expect(data.startsWith(FACTORY_BYTECODE_REVERT)).toBe(true);
      const [target, , factory] = decodeAbiParameters(
        parseAbiParameters("address, bytes, address, bytes, uint256"),
        `0x${data.slice(FACTORY_BYTECODE_REVERT.length)}`,
      );
      expect([target, factory]).toEqual([lens, getAddress(DEPLOYMENT_PROXY)]);
    }
  });

  it("rebinds one compiled lens to other vaults, and reads history directly and in batch", async () => {
    const vault1: Vault = { address: await anvil.deployVault(2n), abi: vaultAbi };
    const vault2: Vault = { address: await anvil.deployVault(2n), abi: vaultAbi };
    await anvil.write(vault1.address, "setBalances", [[bob], [10n]]);
    const older = await anvil.write(vault2.address, "setBalances", [[bob], [20n]]);
    await anvil.write(vault1.address, "setBalances", [[bob], [11n]]);
    await anvil.write(vault2.address, "setBalances", [[bob], [21n]]);
    const { client } = deploylessClient();
    const read1 = built.positionFor(vault1).connect(client);
    const read2 = built.positionFor(vault2).connect(client);

    expect(await read1(bob, { blockNumber: older })).toEqual({ shares: 10n, assets: 20n });
    expect(await read2(bob, { blockNumber: older })).toEqual({ shares: 20n, assets: 40n });
    expect(await read1(bob)).toEqual({ shares: 11n, assets: 22n });
    expect((await read2.each([bob], { blockNumber: older })).results).toEqual([{ shares: 20n, assets: 40n }]);
    expect((await read2.each([bob], { blockTag: "latest" })).results).toEqual([{ shares: 21n, assets: 42n }]);

    const [initcode1, initcode2] = [vault1, vault2].map((vault) =>
      encodeDeployData({ ...artifacts.positionFor!, args: [vault.address] }),
    );
    expect(initcode1!.startsWith(artifacts.positionFor!.bytecode)).toBe(true);
    expect(initcode2!.startsWith(artifacts.positionFor!.bytecode)).toBe(true);
    expect(initcode1).not.toBe(initcode2);
    for (const initcode of [initcode1!, initcode2!]) {
      const lens = getContractAddress({
        opcode: "CREATE2",
        from: DEPLOYMENT_PROXY,
        salt: zeroHash,
        bytecode: initcode,
      });
      expect(await anvil.getCode(lens)).toBeUndefined();
    }
    expect(before).toBeLessThan(older);
  });

  it("passes state overrides through, directly and in batch", async () => {
    // MockVault keeps `rate` in slot 3.
    const stateOverride = [
      {
        address: vaultA.address,
        stateDiff: [{ slot: numberToHex(3, { size: 32 }), value: numberToHex(10, { size: 32 }) }],
      },
    ];
    const { client } = deploylessClient();
    const read = built.positionFor(vaultA).connect(client);

    expect(await read(bob, { stateOverride })).toEqual({ shares: 5n, assets: 50n });
    expect((await read.each([bob], { stateOverride })).results).toEqual([{ shares: 5n, assets: 50n }]);
  });

  it("accepts a production-style vault ABI: overloads, tuples and nested tuples", async () => {
    await anvil.write(vaultA.address, "setConfig", [
      pad(bob, { size: 32 }),
      { cap: 1000n, enabled: true, removableAt: 0n },
    ]);
    const read = built.exposureFor(vaultA).connect(anvil.client);

    expect(await read(bob)).toEqual({ redeemable: 10n, cap: 1000n, enabled: true });
    expect(await read(alice)).toEqual({ redeemable: 22n, cap: 0n, enabled: false });
  });

  it("refuses to read a source descriptor", () => {
    expect(() => positionFor(vaultA).connect(anvil.client)).toThrow(/source descriptor.*#lenses/);
  });
});
