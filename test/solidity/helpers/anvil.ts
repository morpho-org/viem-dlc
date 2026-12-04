/**
 * One Anvil per test file, on a port Anvil binds itself, with the vault fixture compiled by the
 * same solc the build uses.
 */
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  type Abi,
  type Address,
  createPublicClient,
  createWalletClient,
  type Hash,
  type Hex,
  http,
  TransactionReceiptNotFoundError,
} from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { foundry } from "viem/chains";

import { compile } from "../../../src/solidity/build/compile.js";

const ANVIL_ACCOUNT_0 = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

export const hasAnvil = (() => {
  try {
    execFileSync("anvil", ["--version"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
})();

/** In CI a missing Anvil is a failure, not a skip: these tests are what proves a lens executes. */
export const requireAnvil = (): boolean => {
  if (!hasAnvil && process.env.CI) throw new Error("anvil is not on PATH, and the solidity tests need it in CI");
  return hasAnvil;
};

/**
 * Starts Anvil on a port Anvil itself binds, read from what it prints. A port found free beforehand
 * can be found free by another test file in the same moment, and then both talk to one node.
 */
const listen = (): Promise<{ child: ChildProcess; port: number }> =>
  new Promise((resolve, reject) => {
    const child = spawn("anvil", ["--port", "0"], { stdio: ["ignore", "pipe", "ignore"] });
    let printed = "";
    let listening = false;
    const failed = (cause: Error) => {
      clearTimeout(timer);
      child.kill();
      reject(cause);
    };
    const timer = setTimeout(() => failed(new Error(`anvil did not say where it listens: ${printed}`)), 30_000);
    child.once("error", failed);
    child.once("exit", (code) => {
      if (!listening) failed(new Error(`anvil exited with code ${code} before listening: ${printed}`));
    });
    // Read to the end of its life, so that Anvil never waits on a full pipe.
    child.stdout?.on("data", (chunk: Buffer) => {
      if (listening) return;
      printed += chunk.toString();
      const port = /Listening on 127\.0\.0\.1:(\d+)/.exec(printed)?.[1];
      if (port === undefined) return;
      listening = true;
      clearTimeout(timer);
      resolve({ child, port: Number(port) });
    });
  });

const notYet = (cause: unknown): undefined => {
  if (cause instanceof TransactionReceiptNotFoundError) return undefined;
  throw cause;
};

const vault = compile(
  "MockVault",
  fs.readFileSync(fileURLToPath(new URL("../fixtures/MockVault.sol", import.meta.url)), "utf8"),
  path.resolve("node_modules", ".cache", "viem-dlc-solidity"),
);
if ("errors" in vault) throw new Error(JSON.stringify(vault.errors));
export const mockVault = vault;

export async function startAnvil() {
  const { child, port } = await listen();
  const url = `http://127.0.0.1:${port}`;
  const client = createPublicClient({ chain: foundry, transport: http(url), pollingInterval: 10 });
  const wallet = createWalletClient({
    chain: foundry,
    transport: http(url),
    account: privateKeyToAccount(ANVIL_ACCOUNT_0),
  });

  // Anvil mines each transaction as it arrives and then no block until the next one. viem's receipt
  // wait asks again only when a block arrives, so after one early miss it would wait forever.
  const mined = async (hash: Hash) => {
    let receipt = await client.getTransactionReceipt({ hash }).catch(notYet);
    while (!receipt) {
      await new Promise((resolve) => setTimeout(resolve, 10));
      receipt = await client.getTransactionReceipt({ hash }).catch(notYet);
    }
    if (receipt.status !== "success") throw new Error(`transaction ${hash} reverted`);
    return receipt;
  };

  return {
    url,
    client,
    /** Deploys a `MockVault` at `rate` assets per share. */
    async deployVault(rate: bigint): Promise<Address> {
      const hash = await wallet.deployContract({ abi: mockVault.abi, bytecode: mockVault.bytecode, args: [rate] });
      return (await mined(hash)).contractAddress!;
    },
    async write(address: Address, functionName: string, args: readonly unknown[]): Promise<bigint> {
      const hash = await wallet.writeContract({ address, abi: mockVault.abi as Abi, functionName, args } as never);
      return (await mined(hash)).blockNumber;
    },
    getCode: (address: Address): Promise<Hex | undefined> => client.getCode({ address }),
    stop: () => void child.kill(),
  };
}
