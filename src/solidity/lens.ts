import type { Abi, AbiFunction, AbiParameter, AbiParameterToPrimitiveType, Address, Client, ParseAbiItem } from "viem";
import { parseAbiItem } from "viem";

import type { ReadLensParameters } from "../actions/read-lens.js";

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
    : Inputs<signature> extends readonly [{ name: string; type: infer type extends string }]
      ? type extends `tuple${string}`
        ? "a lens input is of an elementary or array type"
        : unknown
      : "a lens signature declares exactly one named input";

export type LensParameters<signature extends string, slot extends string> = Pick<
  ReadLensParameters<Abi, string>,
  "blockNumber" | "blockTag" | "stateOverride" | "batch" | "cache"
> & {
  /** One item per call of the lens's entry point. */
  args: readonly LensInput<signature>[];
} & ([slot] extends [never] ? { contracts?: undefined } : { contracts: { [name in slot]: Address } });

/** A lens: a viem-style action over its items, through `readLens`. */
export type Lens<signature extends string = string, output extends Output = Output, slot extends string = string> = (
  client: Client,
  parameters: LensParameters<signature, slot>,
) => Promise<{ results: LensOutput<output>[]; skipped: number[] }>;

declare const shape: unique symbol;

/**
 * A lens as its source defines it: composable with `.using`, and not callable. Read it through
 * `#lenses`, whose types are `Built<typeof import('./lenses.ts')>`.
 */
export interface LensSource<
  signature extends string = string,
  output extends Output = Output,
  slot extends string = string,
> {
  /** What the built lens is, for the types. Never set. */
  readonly [shape]?: { signature: signature; output: output; slot: slot };
  /**
   * This lens with some slots bound to the parent's slots of other names:
   * `sharesOf.using({ vault: 'source' })`. Renames chain, and an `undefined` name keeps the slot's.
   */
  using<const rename extends { readonly [name in slot]?: string }>(
    rename: rename,
  ): LensSource<
    signature,
    output,
    { [name in slot]: name extends keyof rename ? (rename[name] extends string ? rename[name] : name) : name }[slot]
  >;
}

/** The built lens a source lens becomes. */
export type BuiltLens<source> =
  source extends LensSource<infer signature, infer output, infer slot> ? Lens<signature, output, slot> : never;

/** The built types of a lenses module's exports: `Built<typeof import('./lenses.ts')>`. */
export type Built<module> = { [name in keyof module]: BuiltLens<module[name]> };

/** The slots a `.using` record declares: its ABIs' names, and every child's slots. */
type Slots<using> = {
  [name in keyof using]: using[name] extends Abi
    ? name & string
    : using[name] extends LensSource<string, Output, infer slot>
      ? slot
      : never;
}[keyof using];

/** What `view`, `.using` and the template recorded. The build reads it; nothing at runtime does. */
export type Definition = {
  signature: string;
  item: AbiFunction;
  /** The one input of `item`. */
  input: AbiParameter;
  output: Output;
  using: Readonly<Record<string, Abi | LensSource>>;
  body: string;
  /** The stack where the template was written, to map solc errors back to it. */
  stack: string;
};

const definition = Symbol.for("@morpho-org/viem-dlc/solidity.definition");
const renamed = Symbol.for("@morpho-org/viem-dlc/solidity.renamed");

/** A slot rename, as `.using` records it: `undefined` keeps the slot's name. */
export type Rename = Readonly<Record<string, string | undefined>>;

/** The definition behind a source lens, and the renames applied to it, in order. */
export const sourceOf = (value: unknown): { definition: Definition; renames: readonly Rename[] } | undefined => {
  const found = (value as { [definition]?: Definition } | null | undefined)?.[definition];
  return found && { definition: found, renames: (value as { [renamed]?: readonly Rename[] })[renamed] ?? [] };
};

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

/** A source lens: it throws when called, and `.using` renames its slots. */
function source(found: Definition, renames: readonly Rename[] = []): LensSource {
  const lens = () => {
    throw new Error(
      `${found.signature}: this is the source lens, which only describes it. Read it through the built lenses (\`#lenses\`) that buildLenses emits.`,
    );
  };
  return Object.assign(lens, {
    [definition]: found,
    [renamed]: renames,
    using: (next: Rename) => source(found, [...renames, next]),
  }) as LensSource;
}

/**
 * Declares a lens. `signature` is its one public function, with exactly one named input, and
 * `output` what it returns. `.using` names what the body reads: an ABI declares a slot, a contract
 * the caller names by address, and a lens is a child. The tagged template is the body: raw
 * Solidity, copied verbatim into the generated contract.
 */
export function view<const signature extends string, const output extends Output>(
  signature: signature & CheckSignature<signature>,
  output: output,
) {
  const item = parseAbiItem(`function ${signature}` as string);
  const input = item.type === "function" && item.inputs.length === 1 ? item.inputs[0] : undefined;
  if (
    item.type !== "function" ||
    !IDENTIFIER.test(item.name) ||
    !input ||
    !IDENTIFIER.test(input.name ?? "") ||
    input.type.startsWith("tuple")
  )
    throw new Error(`view('${signature}'): a lens takes exactly one named input of an elementary or array type`);

  return {
    using: <const using extends Readonly<Record<string, Abi | LensSource>>>(using: using) =>
      function body(
        strings: TemplateStringsArray,
        ...substitutions: never[]
      ): LensSource<signature, output, Slots<using>> {
        const misnamed = Object.keys(using).find((alias) => !IDENTIFIER.test(alias));
        if (misnamed !== undefined) throw new Error(`${signature}: .using({ ${misnamed} }) is not a name without $`);
        if (substitutions.length > 0)
          throw new Error(`${signature}: \${} substitutions are refused; pass values through .using({ ... })`);
        const site: { stack?: string } = {};
        Error.captureStackTrace(site, body);
        return source({
          signature,
          item,
          input,
          output,
          using,
          body: strings.raw[0]!,
          stack: site.stack ?? "",
        }) as LensSource<signature, output, Slots<using>>;
      },
  };
}
