import type {
  Abi,
  AbiFunction,
  AbiParameterToPrimitiveType,
  Address,
  BlockTag,
  Client,
  ParseAbiItem,
  StateOverride,
} from "viem";
import { parseAbiItem } from "viem";

import type { ReadLensParameters } from "../actions/read-lens.js";

/** A contract a lens reads: viem's `getContract` handle, or any `{ address, abi }`. */
export type Contract<abi extends Abi = Abi> = { readonly address: Address; readonly abi: abi };

export type Scalar<type extends string = string> = { readonly kind: "scalar"; readonly type: type };
export type Struct<name extends string = string, fields extends Record<string, Scalar> = Record<string, Scalar>> = {
  readonly kind: "struct";
  readonly name: name;
  readonly fields: fields;
};
export type Output = Scalar | Struct;

type Inputs<signature extends string> =
  ParseAbiItem<`function ${signature}`> extends { inputs: infer inputs } ? inputs : never;

/** The one input a lens signature declares, as viem encodes it. */
export type LensInput<signature extends string> =
  Inputs<signature> extends readonly [infer input extends { type: string }]
    ? AbiParameterToPrimitiveType<input>
    : never;

/** What a lens returns, as viem decodes it: a scalar's primitive, or a struct's named fields. */
export type LensOutput<output extends Output> =
  output extends Struct<string, infer fields>
    ? { -readonly [name in keyof fields]: AbiParameterToPrimitiveType<{ type: fields[name]["type"] }> }
    : output extends Scalar<infer type>
      ? AbiParameterToPrimitiveType<{ type: type }>
      : never;

type CheckSignature<signature extends string> = string extends signature
  ? unknown
  : [Inputs<signature>] extends [never]
    ? "invalid lens signature: write it like 'sharesOf(address owner)'"
    : Inputs<signature> extends readonly [unknown]
      ? unknown
      : "a lens signature declares exactly one input";

export type ReadOptions = { blockNumber?: bigint; blockTag?: BlockTag; stateOverride?: StateOverride };
export type EachOptions = ReadOptions & Pick<ReadLensParameters<Abi, string>, "batch" | "cache">;

export interface Reader<input, output> {
  (input: input, options?: ReadOptions): Promise<output>;
  /** One element per input, through `readLens`: `results` dense and ordered, `skipped` indices into `inputs`. */
  each(inputs: readonly input[], options?: EachOptions): Promise<{ results: output[]; skipped: number[] }>;
}

export interface Lens<signature extends string = string, output extends Output = Output> {
  connect(client: Client): Reader<LensInput<signature>, LensOutput<output>>;
}

/** What `view`, `.using` and the template recorded. The build reads it; nothing at runtime does. */
export type Definition = {
  signature: string;
  item: AbiFunction;
  output: Output;
  using: Readonly<Record<string, unknown>>;
  body: string;
  /** The stack where the template was written, to map solc errors back to it. */
  stack: string;
};

const definition = Symbol.for("@morpho-org/viem-dlc/solidity.definition");

export const definitionOf = (value: unknown): Definition | undefined =>
  (value as { [definition]?: Definition } | null | undefined)?.[definition];

const contracts = Symbol.for("@morpho-org/viem-dlc/solidity.contracts");

/** The ABIs a `withContracts` factory captures, one per parameter. */
export const contractsOf = (value: unknown): readonly Abi[] | undefined =>
  typeof value === "function" ? (value as { [contracts]?: readonly Abi[] })[contracts] : undefined;

/** One contract per ABI, in order. */
export type Contracts<abis extends readonly Abi[]> = {
  [i in keyof abis]: { readonly address: Address; readonly abi: abis[i] };
};

/**
 * Declares the contracts a lens factory captures, one ABI per parameter in order. Each parameter is
 * typed from its ABI, and the build reads the ABIs to declare each contract's interface.
 */
export function withContracts<const abis extends readonly Abi[]>(...abis: abis) {
  return <lens>(define: (...contracts: Contracts<abis>) => lens): ((...contracts: Contracts<abis>) => lens) =>
    Object.assign(define, { [contracts]: abis });
}

const sized = (n: string | undefined, step: number, max: number) =>
  n === undefined || (!n.startsWith("0") && Number(n) % step === 0 && Number(n) <= max);

/** An elementary Solidity type as a lens output or struct field: `scalar("uint96")`. */
export function scalar<const type extends string>(type: type): Scalar<type> {
  const [, kind, n] = /^(address|bool|string|bytes|u?int)(\d+)?$/.exec(type) ?? [];
  const valid =
    kind === "bytes" ? sized(n, 1, 32) : kind === "int" || kind === "uint" ? sized(n, 8, 256) : n === undefined;
  if (!kind || !valid) throw new Error(`scalar(${JSON.stringify(type)}): not an elementary Solidity type`);
  return { kind: "scalar", type };
}

export const address = scalar("address");
export const bool = scalar("bool");
export const string = scalar("string");
export const bytes = scalar("bytes");
export const bytes4 = scalar("bytes4");
export const bytes32 = scalar("bytes32");
export const uint8 = scalar("uint8");
export const uint16 = scalar("uint16");
export const uint32 = scalar("uint32");
export const uint64 = scalar("uint64");
export const uint128 = scalar("uint128");
export const uint256 = scalar("uint256");
export const int8 = scalar("int8");
export const int16 = scalar("int16");
export const int32 = scalar("int32");
export const int64 = scalar("int64");
export const int128 = scalar("int128");
export const int256 = scalar("int256");

/** A name an author gives the generated Solidity. Generated names all contain `$`, so no author name can. */
const IDENTIFIER = /^[A-Za-z_]\w*$/;

/** A named struct output; its fields are ABI tuple components in key order. */
export function struct<const name extends string, const fields extends Record<string, Scalar>>(
  name: name,
  fields: fields,
): Struct<name, fields> {
  if (!IDENTIFIER.test(name)) throw new Error(`struct(${JSON.stringify(name)}): not a Solidity identifier`);
  const names = Object.keys(fields);
  if (names.length === 0 || names.some((field) => !IDENTIFIER.test(field) || fields[field]?.kind !== "scalar"))
    throw new Error(`struct ${name}: fields are named scalars, like { shares: uint256 }`);
  return { kind: "struct", name, fields };
}

/**
 * Declares a lens. `signature` is its one public function, with exactly one named input, and
 * `output` what it returns. `.using` names the contracts and child lenses the body reads, and the
 * tagged template is the body: raw Solidity, copied verbatim into the generated contract.
 */
export function view<const signature extends string, const output extends Output>(
  signature: signature & CheckSignature<signature>,
  output: output,
) {
  const item = parseAbiItem(`function ${signature}` as string) as AbiFunction;
  const input = item.inputs[0];
  if (
    item.inputs.length !== 1 ||
    !IDENTIFIER.test(item.name) ||
    !IDENTIFIER.test(input?.name ?? "") ||
    input!.type.startsWith("tuple")
  )
    throw new Error(`view('${signature}'): a lens takes exactly one named input of an elementary or array type`);

  return {
    using: (using: Readonly<Record<string, Contract | { connect(client: Client): unknown }>>) =>
      function body(strings: TemplateStringsArray, ...substitutions: never[]): Lens<signature, output> {
        const misnamed = Object.keys(using).find((alias) => !IDENTIFIER.test(alias));
        if (misnamed !== undefined) throw new Error(`${signature}: .using({ ${misnamed} }) is not a name without $`);
        if (substitutions.length > 0)
          throw new Error(`${signature}: \${} substitutions are refused; pass values through .using({ ... })`);
        const site: { stack?: string } = {};
        Error.captureStackTrace(site, body);
        return {
          [definition]: { signature, item, output, using, body: strings.raw[0]!, stack: site.stack ?? "" },
          connect() {
            throw new Error(
              `${signature}: this is the source descriptor, which only describes the lens. Read it through the built lenses (\`#lenses\`) that buildLenses emits.`,
            );
          },
        } as Lens<signature, output>;
      },
  };
}
