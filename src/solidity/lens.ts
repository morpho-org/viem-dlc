import type { Abi, AbiParameterToPrimitiveType, Address, Client, Hex } from "viem";

import type { ReadLensParameters } from "../actions/read-lens.js";

/** An elementary Solidity type: `scalar("uint96")`, or one of the named ones below. */
export interface Scalar<type extends string = string> {
  readonly kind: "scalar";
  readonly type: type;
}
/** A named Solidity struct; its fields are ABI tuple components in key order. */
export interface Struct<name extends string = string, fields extends Fields = Fields> {
  readonly kind: "struct";
  readonly name: name;
  readonly fields: fields;
}
/** A dynamic Solidity array: `array(address)` is `address[]`. */
export interface ArrayOf<of extends Descriptor = Descriptor> {
  readonly kind: "array";
  readonly of: of;
}
export type Fields = { readonly [field: string]: Descriptor };
/** A Solidity type a lens takes or returns: elementary, a struct, or an array of either. */
export type Descriptor = Scalar | Struct | ArrayOf;

/** A value of `descriptor`'s type, as viem encodes and decodes it. */
export type Value<descriptor> =
  descriptor extends ArrayOf<infer of>
    ? readonly Value<of>[]
    : descriptor extends Struct<string, infer fields>
      ? { -readonly [name in keyof fields]: Value<fields[name]> }
      : descriptor extends Scalar<infer type>
        ? AbiParameterToPrimitiveType<{ type: type }>
        : never;

/** A signature's parts, when it declares exactly one named input. */
type Signature<signature extends string> = signature extends `${infer name}(${infer type} ${infer param})`
  ? `${name}${type}${param}` extends `${string}${" " | "," | "(" | ")"}${string}`
    ? never
    : { name: name; type: type; param: param }
  : never;

type CheckSignature<signature extends string> = string extends signature
  ? unknown
  : [Signature<signature>] extends [never]
    ? "a lens signature declares exactly one named input, like 'sharesOf(address owner)'"
    : unknown;

type Elementary = "address" | "bool" | "string" | "bytes" | `bytes${number}` | `uint${number}` | `int${number}`;

/** The descriptor a signature's type names: elementary, a struct in `structs`, or an array of either. */
type TypeOf<type extends string, structs> = type extends `${infer of}[]`
  ? TypeOf<of, structs> extends infer element extends Descriptor
    ? [element] extends [never]
      ? never
      : ArrayOf<element>
    : never
  : type extends Elementary
    ? Scalar<type>
    : type extends keyof structs
      ? structs[type] extends infer struct extends Descriptor
        ? struct
        : never
      : never;

type StructsOf<using> = {
  [name in keyof using as using[name] extends Struct<infer struct> ? struct : never]: using[name];
};

type InputOf<signature extends string, using> =
  Signature<signature> extends { type: infer type extends string } ? TypeOf<type, StructsOf<using>> : never;

export type LensParameters<input extends Descriptor, slot extends string> = Pick<
  ReadLensParameters<Abi, string>,
  "blockNumber" | "blockTag" | "stateOverride" | "blockOverrides" | "batch" | "cache"
> & {
  /** One item per call of the lens's entry point. */
  args: readonly Value<input>[];
} & ([slot] extends [never] ? { contracts?: undefined } : { contracts: { [name in slot]: Address } });

/** A lens: a viem-style action over its items, through `readLens`. */
export type Lens<
  input extends Descriptor = Descriptor,
  output extends Descriptor = Descriptor,
  slot extends string = string,
> = (
  client: Client,
  parameters: LensParameters<input, slot>,
) => Promise<{ results: Value<output>[]; skipped: number[] }>;

declare const shape: unique symbol;

/**
 * A lens as its source defines it: composable with `.using`, and not callable. Read it through
 * `#lenses`, whose types are `Built<typeof import('./lenses.ts')>`.
 */
export interface LensSource<
  input extends Descriptor = Descriptor,
  output extends Descriptor = Descriptor,
  slot extends string = string,
> {
  /** What the built lens is, for the types. Never set. */
  readonly [shape]?: { input: input; output: output; slot: slot };
  /**
   * This lens with some slots bound to the parent's slots of other names:
   * `sharesOf.using({ vault: 'source' })`. Renames chain, and an `undefined` name keeps the slot's.
   */
  using<const rename extends { readonly [name in slot]?: string }>(
    rename: rename,
  ): LensSource<
    input,
    output,
    { [name in slot]: name extends keyof rename ? (rename[name] extends string ? rename[name] : name) : name }[slot]
  >;
}

/** The built lens a source lens becomes. */
export type BuiltLens<source> =
  source extends LensSource<infer input, infer output, infer slot> ? Lens<input, output, slot> : never;

/** The built types of a lenses module's exports: `Built<typeof import('./lenses.ts')>`. */
export type Built<module> = {
  [name in keyof module]: module[name] extends ContractSource ? BuiltContract : BuiltLens<module[name]>;
};

/** The slots a `.using` record declares: its ABIs' names, and every child's slots. */
type Slots<using> = {
  [name in keyof using]: using[name] extends Abi | ContractSource
    ? name & string
    : using[name] extends LensSource<Descriptor, Descriptor, infer slot>
      ? slot
      : never;
}[keyof using];

/** What `view`, `.using` and the template recorded. The build reads it; nothing at runtime does. */
export type Definition = {
  signature: string;
  /** The entry point's name. */
  name: string;
  /** The input's name. */
  param: string;
  input: Descriptor;
  output: Descriptor;
  using: Readonly<Record<string, Abi | LensSource | Struct | ContractSource>>;
  /** The template's raw strings, around its substitutions. */
  strings: readonly string[];
  /** Each `${}` in the template: a contract, written by name, or an ABI, written as its interface's name. */
  substitutions: readonly Substitution[];
  /** The stack where the template was written, to map solc errors back to it. */
  stack: string;
};

const definition = Symbol.for("@morpho-org/viem-dlc/solidity.definition");
const renamed = Symbol.for("@morpho-org/viem-dlc/solidity.renamed");

export const isStruct = (value: Definition["using"][string]): value is Struct =>
  !Array.isArray(value) && "kind" in value && value.kind === "struct";

/** A contract, interface or library in a `.sol` file, as `contract()` recorded it. */
export interface ContractSource<name extends string = string> {
  readonly kind: "contract";
  /** As given: relative to the module that called `contract()`, absolute, or a `file:` URL. */
  readonly path: string;
  /** The contract's name; the file's basename when not given. */
  readonly name: name | undefined;
  /** The stack where `contract()` was called, to resolve a relative path against its module. */
  readonly stack: string;
}

export const isContract = (value: unknown): value is ContractSource =>
  typeof value === "object" && value !== null && "kind" in value && value.kind === "contract";

/**
 * A contract, interface or library from a `.sol` file. `path` is relative to the calling module, or
 * a `URL`; `name` defaults to the file's basename. The file may import others by relative path.
 * Export it from the lenses module to get its ABI and bytecode from the build.
 */
export function contract<const name extends string = string>(path: string | URL, name?: name): ContractSource<name> {
  const site: { stack?: string } = {};
  Error.captureStackTrace(site, contract);
  return { kind: "contract", path: path instanceof URL ? path.href : path, name, stack: site.stack ?? "" };
}

/** What the build makes of an exported contract. */
export type BuiltContract = { abi: Abi; bytecode: Hex; deployedBytecode: Hex };

/** What a template may substitute: a contract value, or an ABI, which stands for its generated interface. */
export type Substitution = Abi | ContractSource;

/** A slot rename, as `.using` records it: `undefined` keeps the slot's name. */
export type Rename = Readonly<Record<string, string | undefined>>;

/** The definition behind a source lens, and the renames applied to it, in order. */
export const sourceOf = (value: unknown): { definition: Definition; renames: readonly Rename[] } | undefined => {
  const found = (value as { [definition]?: Definition } | null | undefined)?.[definition];
  return found && { definition: found, renames: (value as { [renamed]?: readonly Rename[] })[renamed] ?? [] };
};

const sized = (n: string | undefined, step: number, max: number) =>
  n !== undefined && !n.startsWith("0") && Number(n) % step === 0 && Number(n) <= max;

const elementary = (type: string) => {
  const [, kind, n] = /^(address|bool|string|bytes|u?int)(\d+)?$/.exec(type) ?? [];
  if (kind === "bytes") return n === undefined || sized(n, 1, 32);
  return kind === "int" || kind === "uint" ? sized(n, 8, 256) : kind !== undefined && n === undefined;
};

/** An elementary Solidity type as a lens input, output or struct field: `scalar("uint96")`. */
export function scalar<const type extends string>(type: type): Scalar<type> {
  if (!elementary(type)) throw new Error(`scalar(${JSON.stringify(type)}): not an elementary Solidity type`);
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

/** A dynamic array of `of`: `array(address)` is `address[]`, `array(Leg)` is `Leg[]`. */
export function array<const of extends Descriptor>(of: of): ArrayOf<of> {
  return { kind: "array", of };
}

/** A name an author gives the generated Solidity. Generated names all contain `$`, so no author name can. */
const IDENTIFIER = /^[A-Za-z_]\w*$/;

/** A named struct, usable as a lens's output, in its signature once it is in `.using`, and in the body. */
export function struct<const name extends string, const fields extends Fields>(
  name: name,
  fields: fields,
): Struct<name, fields> {
  if (!IDENTIFIER.test(name)) throw new Error(`struct(${JSON.stringify(name)}): not a Solidity identifier`);
  const names = Object.keys(fields);
  if (names.length === 0 || names.some((field) => !IDENTIFIER.test(field)))
    throw new Error(`struct ${name}: fields are named descriptors, like { shares: uint256 }`);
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
 * Declares a lens. `signature` is its one public function, with exactly one named input whose type
 * is elementary, a struct in `.using`, or an array of either; `output` is what it returns. `.using`
 * names what the body reads: an ABI or a `contract()` declares a slot, a contract the caller names by
 * address; a lens is a child; a struct is declared for the signature and the body. The tagged template
 * is the body: raw Solidity, copied verbatim into the generated contract, where `${contract}` writes the
 * contract's name (importing its file) and `${abi}` the name of the ABI's generated interface.
 */
export function view<const signature extends string, const output extends Descriptor>(
  signature: signature & CheckSignature<signature>,
  output: output,
) {
  const [, name, type, param] = /^([A-Za-z_]\w*)\(([A-Za-z_]\w*(?:\[\])*) ([A-Za-z_]\w*)\)$/.exec(signature) ?? [];
  if (!name || !type || !param)
    throw new Error(`view('${signature}'): a lens takes exactly one named input, like 'sharesOf(address owner)'`);

  return {
    using: <const using extends Readonly<Record<string, Abi | LensSource | Struct | ContractSource>>>(using: using) =>
      function body(
        strings: TemplateStringsArray,
        ...substitutions: Substitution[]
      ): LensSource<InputOf<signature, using>, output, Slots<using>> {
        const misnamed = Object.keys(using).find((alias) => !IDENTIFIER.test(alias));
        if (misnamed !== undefined) throw new Error(`${signature}: .using({ ${misnamed} }) is not a name without $`);
        if (substitutions.some((value) => !Array.isArray(value) && !isContract(value)))
          throw new Error(
            `${signature}: a \${} substitution is an ABI or a contract() value; pass other values through .using({ ... })`,
          );
        const structs = new Map<string, Struct>();
        for (const [alias, value] of Object.entries(using)) {
          if (!isStruct(value)) continue;
          if (value.name !== alias) throw new Error(`${signature}: .using({ ${alias} }) names struct ${value.name}`);
          structs.set(alias, value);
        }
        const resolve = (type: string): Descriptor => {
          if (type.endsWith("[]")) return array(resolve(type.slice(0, -2)));
          const found = structs.get(type) ?? (elementary(type) ? scalar(type) : undefined);
          if (!found) throw new Error(`${signature}: ${type} is neither elementary nor a struct in .using`);
          return found;
        };
        const site: { stack?: string } = {};
        Error.captureStackTrace(site, body);
        return source({
          signature,
          name,
          param,
          input: resolve(type),
          output,
          using,
          strings: strings.raw,
          substitutions,
          stack: site.stack ?? "",
        }) as LensSource<InputOf<signature, using>, output, Slots<using>>;
      },
  };
}
