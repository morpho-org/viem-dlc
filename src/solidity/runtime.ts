import type { Abi, AbiFunction, Address, Hex } from "viem";
import { concat, encodeDeployData, getContractAddress, keccak256, zeroHash } from "viem";

import { type LensClient, readLens } from "../actions/read-lens.js";

import type { Lens, LensParameters } from "./lens.js";

/** The deterministic deployment proxy: `salt || initcode` in, CREATE2 out. Most chains carry it. */
export const DETERMINISTIC_DEPLOYMENT_PROXY: Address = "0x4e59b44847b379578588920ca78fbf26c0b4956c";

export type LensArtifact = {
  abi: Abi;
  bytecode: Hex;
  /** The slots the constructor takes, in its order. */
  slots: readonly string[];
};

/**
 * A built lens: binding the `contracts` appends their addresses to the compiled creation bytecode,
 * and the items go through `readLens`, labelled `<function>@<code hash>` with the caller's `label`
 * appended after a colon; a `cache` without a `blobKey` gets `<function>@<code hash>/<lens address>`. Emitted by `buildLenses`; call it yourself only with an artifact it produced.
 */
export function lensFromArtifact({ abi, bytecode, slots }: LensArtifact): Lens {
  const abiFunction = abi.find((item) => item.type === "function");
  if (!abiFunction)
    throw new Error("lensFromArtifact: the artifact declares no function; pass an artifact buildLenses wrote");
  const functionName = abiFunction.name;
  let ownLabel: string | undefined;
  return async (
    client: LensClient,
    { contracts, label, cache, ...parameters }: LensParameters<AbiFunction, string>,
  ) => {
    const missing = slots.find((slot) => contracts?.[slot] === undefined);
    if (missing !== undefined) throw new Error(`${functionName}: contracts.${missing} is missing`);
    ownLabel ??= `${functionName}@${keccak256(bytecode).slice(2, 10)}`;
    const initcode = encodeDeployData({ abi, bytecode, args: slots.map((slot) => contracts[slot]) });
    const address = getContractAddress({
      opcode: "CREATE2",
      from: DETERMINISTIC_DEPLOYMENT_PROXY,
      salt: zeroHash,
      bytecode: initcode,
    });
    return readLens(client, {
      ...parameters,
      label: label === undefined ? ownLabel : `${ownLabel}:${label}`,
      cache: cache && { ...cache, blobKey: cache.blobKey ?? `${ownLabel}/${address}` },
      abi,
      functionName,
      address,
      factory: DETERMINISTIC_DEPLOYMENT_PROXY,
      factoryData: concat([zeroHash, initcode]),
    });
  };
}
