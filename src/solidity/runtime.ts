import type { Abi, AbiFunction, Address, Hex } from "viem";
import { concat, encodeDeployData, getContractAddress, keccak256, zeroHash } from "viem";

import { type LensClient, type ReadLensReturnType, readLens } from "../actions/read-lens.js";

import type { LensParameters, LensRegistry } from "./lens.js";

/** The deterministic deployment proxy: `salt || initcode` in, CREATE2 out. Most chains carry it. */
export const DETERMINISTIC_DEPLOYMENT_PROXY: Address = "0x4e59b44847b379578588920ca78fbf26c0b4956c";

/** A compiled lens, as the build writes it into the registry. */
export type LensArtifact = {
  abi: Abi;
  bytecode: Hex;
  /** The slots the constructor takes, in its order. */
  slots: readonly string[];
  /** The namespace the lens was `scoped()` to, when it was. */
  namespace?: string;
};

type ArtifactRead = (
  client: LensClient,
  parameters: LensParameters<AbiFunction, string>,
) => Promise<ReadLensReturnType<Abi, string>>;

const reads = new WeakMap<LensArtifact, ArtifactRead>();

/**
 * Reads a compiled lens: binding the `contracts` appends their addresses to its creation bytecode, and the
 * items go through `readLens`, labelled `<function>@<code hash>` with the caller's `label` appended after a
 * colon; a `cache` without a `blobKey` gets `<function>@<code hash>/<lens address>`. One per artifact.
 */
export function lensFromArtifact(artifact: LensArtifact): ArtifactRead {
  const known = reads.get(artifact);
  if (known) return known;
  const { abi, bytecode, slots } = artifact;
  const abiFunction = abi.find((item) => item.type === "function");
  if (!abiFunction) throw new Error("lensFromArtifact: the artifact declares no function; pass one the build wrote");
  const functionName = abiFunction.name;
  let ownLabel: string | undefined;
  const read: ArtifactRead = async (client, { contracts, label, cache, ...parameters }) => {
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
  reads.set(artifact, read);
  return read;
}

/**
 * A client decorator that gives the client lenses to call: `client.extend(withLenses(appLenses, sdkLenses))`.
 * It merges the registries, and the client's own when it has some, so several packages can each ship
 * theirs. Two registries holding different lenses under one key throw.
 */
export function withLenses(...registries: readonly LensRegistry[]) {
  return (client: object): { lenses: LensRegistry } => {
    const lenses: Record<string, LensArtifact> = {};
    for (const registry of [(client as { lenses?: LensRegistry }).lenses ?? {}, ...registries])
      for (const [key, artifact] of Object.entries(registry)) {
        const known = lenses[key];
        if (
          known !== undefined &&
          (known.bytecode !== artifact.bytecode || known.slots.join() !== artifact.slots.join())
        ) {
          const [one, other] = [known, artifact].map(({ namespace }) => (namespace ? namespace : "an unscoped build"));
          throw new Error(
            `withLenses: two registries, from ${one} and ${other}, hold different artifacts under ${key}: one lens source, built from different .sol files or with different solc settings. Build them alike, or scope one package's lenses with scoped()`,
          );
        }
        lenses[key] = known ?? artifact;
      }
    return { lenses };
  };
}
