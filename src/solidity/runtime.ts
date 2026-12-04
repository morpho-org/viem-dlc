import type { Abi, Address, Client, Hex } from "viem";
import { concat, encodeDeployData, getContractAddress, zeroHash } from "viem";
import { readContract } from "viem/actions";

import { readLens } from "../actions/read-lens.js";

import type { Contract, EachOptions, Lens, ReadOptions } from "./lens.js";

/** The deterministic deployment proxy: `salt || initcode` in, CREATE2 out. Most chains carry it. */
export const DEPLOYMENT_PROXY: Address = "0x4e59b44847b379578588920ca78fbf26c0b4956c";

export type Artifact = {
  abi: Abi;
  bytecode: Hex;
  /** Which factory arguments the constructor takes, in its order. */
  slots: readonly number[];
};

/**
 * A built factory: binds the contracts it is given to the compiled lens. Binding appends their
 * addresses to the creation bytecode, so every binding shares one compile. Emitted by
 * `buildLenses`; call it yourself only with an artifact it produced.
 */
export function compiled({ abi, bytecode, slots }: Artifact) {
  const functionName = abi.find((item) => item.type === "function")!.name;
  return (...contracts: readonly Contract[]): Lens => {
    const initcode = encodeDeployData({ abi, bytecode, args: slots.map((slot) => contracts[slot]!.address) });
    const target = {
      abi,
      functionName,
      address: getContractAddress({ opcode: "CREATE2", from: DEPLOYMENT_PROXY, salt: zeroHash, bytecode: initcode }),
      factory: DEPLOYMENT_PROXY,
      factoryData: concat([zeroHash, initcode]),
    };
    return {
      connect: (client: Client) =>
        Object.assign(
          (input: unknown, { blockNumber, blockTag, stateOverride }: ReadOptions = {}) =>
            readContract(client, {
              ...target,
              args: [input],
              ...(blockNumber === undefined ? { blockTag } : { blockNumber }),
              stateOverride,
            } as never),
          {
            each: (inputs: readonly unknown[], options: EachOptions = {}) =>
              readLens(client, { ...target, args: inputs, ...options } as never),
          },
        ) as never,
    };
  };
}
