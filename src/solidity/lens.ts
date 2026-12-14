import type {
  Abi,
  AbiFunction,
  AbiParameter,
  AbiParameterKind,
  AbiParameterToPrimitiveType,
  Address,
  Hex,
  ParseAbiItem,
  UnionPick,
} from "viem";
import { keccak256, parseAbiItem, stringToBytes } from "viem";

import type { LensClient, ReadLensParameters } from "../actions/read-lens.js";

import { type LensArtifact, lensFromArtifact } from "./runtime.js";

/** The function a lens's entry point is, for the types. */
type SoleParameterType<
  abiFunction extends AbiFunction,
  kind extends AbiParameterKind,
> = abiFunction[kind] extends readonly [infer parameter extends AbiParameter]
  ? AbiParameterToPrimitiveType<parameter, kind>
  : unknown;

type LensCache = NonNullable<ReadLensParameters<Abi, string>["cache"]>;

export type LensParameters<abiFunction extends AbiFunction, slot extends string> = UnionPick<
  ReadLensParameters<Abi, string>,
  "blockNumber" | "blockTag" | "blockHash" | "requireCanonical" | "stateOverride" | "blockOverrides" | "batch" | "label"
> & {
  /** One item per call of the lens's entry point. */
  args: readonly SoleParameterType<abiFunction, "inputs">[];
  /** `blobKey` defaults to the lens's own label and address: `<function>@<code hash>/<lens address>`. */
  cache?: Omit<LensCache, "blobKey"> & { blobKey?: string };
} & ([slot] extends [never] ? { contracts?: undefined } : { contracts: { [name in slot]: Address } });

/** What the lens build writes, and `withLenses` puts on a client: each lens's artifact by its key. */
export type LensRegistry = Readonly<Record<string, LensArtifact>>;

/** A client a lens reads through: a `deployless` or `cache` transport, and lenses from `withLenses`. */
export type LensRegistryClient = LensClient & { lenses: LensRegistry };

type LensResult<abiFunction extends AbiFunction> = Promise<{
  results: SoleParameterType<abiFunction, "outputs">[];
  skipped: number[];
}>;

declare const phantomTypes: unique symbol;

/** What a lens is to a parent's `.using`: its types, and `.rename`. */
export interface ComposableLens<abiFunction extends AbiFunction = AbiFunction, slot extends string = string> {
  /** What the lens is, for the types. Never set. */
  readonly [phantomTypes]?: { abiFunction: abiFunction; slot: slot };
  /**
   * This lens with some slots bound to the parent's slots of other names:
   * `sharesOf.rename({ vault: 'source' })`. Renames chain, and an `undefined` name keeps the slot's.
   */
  rename<const rename extends { readonly [name in slot]?: string }>(
    rename: rename,
  ): Lens<
    abiFunction,
    { [name in slot]: name extends keyof rename ? (rename[name] extends string ? rename[name] : name) : name }[slot]
  >;
}

/**
 * A lens: a viem-style action over its items, through `readLens`, and a child a parent's `.using` composes.
 * Calling it finds its compiled artifact in `client.lenses` by its key. `abiFunction` is its entry point's ABI.
 */
export interface Lens<abiFunction extends AbiFunction = AbiFunction, slot extends string = string>
  extends ComposableLens<abiFunction, slot> {
  (client: LensRegistryClient, parameters: LensParameters<abiFunction, slot>): LensResult<abiFunction>;
}

/** The slots a `.using` record declares: its ABIs' and contracts' names, and every child's slots. */
type Slots<using> = {
  [name in keyof using]: using[name] extends Abi | ContractSource
    ? name & string
    : using[name] extends ComposableLens<AbiFunction, infer slot>
      ? slot
      : never;
}[keyof using];

/** A union as a tuple, in no particular order: abitype parses struct signatures from a tuple. */
type UnionToTuple<union, last = LastOf<union>> = [union] extends [never]
  ? []
  : [...UnionToTuple<Exclude<union, last>>, last];
type LastOf<union> = (union extends unknown ? (_: () => union) => void : never) extends (_: infer last) => void
  ? last extends () => infer type
    ? type
    : never
  : never;

/** `s` with whitespace collapsed as `collapse` does at run time: abitype parses one line. */
type Collapse<s extends string> = s extends `${infer head}${"\n" | "\t" | "\r"}${infer tail}`
  ? Collapse<`${head} ${tail}`>
  : s extends `${infer head}  ${infer tail}`
    ? Collapse<`${head} ${tail}`>
    : s extends `${infer head}( ${infer tail}`
      ? Collapse<`${head}(${tail}`>
      : s extends `${infer head} )${infer tail}`
        ? Collapse<`${head})${tail}`>
        : s extends ` ${infer tail}`
          ? Collapse<tail>
          : s extends `${infer head} `
            ? Collapse<head>
            : s;

/** A signature or struct on one line, its whitespace runs single spaces, none inside parentheses. */
const collapse = (text: string) => text.replace(/\s+/g, " ").replace(/\( /g, "(").replace(/ \)/g, ")").trim();

/** A lens signature's parts, when it has one named input and one output. */
type SignatureParts<signature extends string> =
  signature extends `${infer functionName}(${infer inputType} ${infer inputName}) returns (${infer outputType})`
    ? `${functionName}${inputType}${inputName}` extends `${string}${" " | "," | "(" | ")"}${string}`
      ? never
      : outputType extends `${string}${"," | "(" | ")"}${string}`
        ? never
        : { functionName: functionName; inputType: inputType; inputName: inputName; outputType: outputType }
    : never;

type DataLocation = "memory" | "calldata" | "storage";

type CheckSignature<signature extends string> = string extends signature
  ? unknown
  : signature extends `${string}${" " | "("}${DataLocation}${" " | ")"}${string}`
    ? "drop the data location: lens signatures name types only, like 'legsOf(Key key) returns (Leg[])'"
    : [SignatureParts<signature>] extends [never]
      ? "a lens has one named input and one output, like 'sharesOf(address owner) returns (uint256)'"
      : unknown;

/** The entry point's ABI, parsed by abitype with the structs `.using` holds. */
type LensAbiFunction<signature extends string, using> = ParseAbiItem<
  [
    ...UnionToTuple<{ [name in keyof using]: using[name] extends Struct<infer struct> ? struct : never }[keyof using]>,
    signature extends `${infer head} returns ${infer output}` ? `function ${head} view returns ${output}` : never,
  ]
>;

/** What `view`, `.using` and the template recorded. The build reads it, and a call hashes it into its key. */
export type Definition = {
  /** The namespace `scoped()` gave the lens; `""` for `view` itself. */
  namespace: string;
  signature: string;
  functionName: string;
  inputName: string;
  /** The input's and the output's Solidity types, as the signature writes them. */
  inputType: string;
  outputType: string;
  /** The output's name, when the signature gives one: the entry point returns it by that name. */
  outputName: string | undefined;
  using: Readonly<Record<string, Abi | ComposableLens | Struct | ContractSource>>;
  /** The template's raw strings, around its substitutions. */
  strings: readonly string[];
  /** Each `${}` in the template: a contract, written by name. */
  substitutions: readonly Substitution[];
  /** The stack where the template was written, to map solc errors back to it. Formatted when first read. */
  readonly stack: string;
};

const DEFINITION = Symbol.for("@morpho-org/viem-dlc/solidity.definition");
const RENAMES = Symbol.for("@morpho-org/viem-dlc/solidity.renamed");

/** A struct field as Solidity declares it: its type, then its name. */
export type StructField = readonly [type: string, name: string];

/** A Solidity struct, from `struct()`. */
export interface Struct<signature extends string = string> {
  readonly kind: "struct";
  /** The full struct signature, `struct Leg { address token; uint256 amount; }`, as abitype parses it. */
  readonly signature: signature;
  readonly name: string;
  readonly fields: readonly StructField[];
  /** The contract whose file declares this struct, when `.from()` named one. */
  readonly declaredIn: ContractSource | undefined;
  /**
   * This struct as `contract`'s file declares it, inside that contract or at file level. The build
   * checks the layout against the declaration, and the lens uses the declaration itself.
   */
  from(contract: ContractSource): Struct<signature>;
}

export const isStruct = (value: Definition["using"][string]): value is Struct =>
  !Array.isArray(value) && "kind" in value && value.kind === "struct";

/** A contract, interface or library in a `.sol` file, as `contract()` recorded it. */
export interface ContractSource<name extends string = string> {
  readonly kind: "contract";
  /** As written: relative to the module that called `contract()`, an absolute path, or a `file:` URL. */
  readonly path: string;
  /** The contract's name; the file's basename when not given. */
  readonly name: name | undefined;
  /** The stack where `contract()` was called, to resolve a relative path against its module. Formatted when first read. */
  readonly stack: string;
}

/** Whether a `contract()` path is a package specifier, `@scope/pkg/I.sol`, rather than relative or on the filesystem. */
export const isPackagePath = (path: string) => !/^(\.\.?\/|\/|[A-Za-z]:[\\/]|file:)/.test(path);

export const isContract = (value: unknown): value is ContractSource =>
  typeof value === "object" && value !== null && "kind" in value && value.kind === "contract";

/**
 * A contract, interface or library from a `.sol` file. `path` is relative to the calling module, a package
 * specifier (`@scope/pkg/I.sol`, found in `node_modules` as Solidity imports are), or an absolute path or
 * `file:` URL string; `name` defaults to the file's basename. The file may import others
 * by relative path. Nothing is read or resolved here: the build resolves `path` against the module the
 * call is in, which it learns from the call's stack. Export it from a lenses module to get its ABI and
 * bytecode from the build.
 */
export function contract<const name extends string = string>(path: string, name?: name): ContractSource<name> {
  if (typeof path !== "string")
    throw new Error("contract(path): pass the path as a string, relative to this module, not a URL");
  const site: { stack?: string } = {};
  Error.captureStackTrace(site, contract);
  return {
    kind: "contract",
    path,
    name,
    get stack() {
      return site.stack ?? "";
    },
  };
}

/** What the build makes of an exported contract. */
export type BuiltContract = { abi: Abi; bytecode: Hex; deployedBytecode: Hex };

/** What a template may substitute: a contract value, written as its name. */
export type Substitution = ContractSource;

/** A slot rename, as `.rename` records it: `undefined` keeps the slot's name. */
export type Rename = Readonly<Record<string, string | undefined>>;

/** The definition behind a source lens, and the renames applied to it, in order. */
export const sourceOf = (value: unknown): { definition: Definition; renames: readonly Rename[] } | undefined => {
  const definition = (value as { [DEFINITION]?: Definition } | null | undefined)?.[DEFINITION];
  return definition && { definition, renames: (value as { [RENAMES]?: readonly Rename[] })[RENAMES] ?? [] };
};

/** A name an author gives the generated Solidity. Generated names all contain `$`, so no author name can. */
const IDENTIFIER_WITHOUT_DOLLAR = /^[A-Za-z_]\w*$/;
const ELEMENTARY = /^(address|bool|string|bytes\d*|u?int\d*)$/;

/** A type's name without its array suffixes: `Leg` for `Leg[2][]`. */
export const baseTypeOf = (type: string) => type.replace(/(\[\d*\])+$/, "");
export const isElementary = (type: string) => ELEMENTARY.test(baseTypeOf(type));

type CheckStruct<body extends string> = string extends body
  ? unknown
  : body extends `${string}{${string}}`
    ? unknown
    : "write a struct like 'Leg { address token; uint256 amount; }'";

/**
 * A named Solidity struct, written as Solidity without the `struct` keyword:
 * `struct('Leg { address token; uint256 amount; }')`. A lens holds it in `.using` to name it in its
 * signature and body; a struct its fields name must be there too.
 */
export function struct<const body extends string>(
  body: body & CheckStruct<Collapse<body>>,
): Struct<`struct ${Collapse<body>}`> {
  const [, name, fieldList] = /^([A-Za-z_]\w*) ?\{([^{}]*)\}$/.exec(collapse(body)) ?? [];
  const fields = (fieldList ?? "")
    .split(";")
    .map((field) => field.trim())
    .filter(Boolean)
    .map((field) => /^(\S+)\s+([A-Za-z_]\w*)$/.exec(field));
  if (!name || fields.length === 0 || fields.some((field) => !field))
    throw new Error(`struct('${body}'): write a struct like 'Leg { address token; uint256 amount; }'`);
  const structDeclaredIn = (declaredIn: ContractSource | undefined): Struct<`struct ${Collapse<body>}`> => ({
    kind: "struct",
    signature: `struct ${collapse(body)}` as `struct ${Collapse<body>}`,
    name,
    fields: fields.map((field) => [field![1]!, field![2]!] as const),
    declaredIn,
    from: structDeclaredIn,
  });
  return structDeclaredIn(undefined);
}

/** Bumped when what a key covers, or how it's written, changes. */
const KEY_FORMAT = 1;
const definitionHashes = new WeakMap<Definition, Hex>();
const hashing = new Set<Definition>();

const contractIdentity = ({ path, name }: ContractSource) => ["contract", path, name ?? null];

/** One `.using` entry as the key sees it. */
function usingIdentity(definition: Definition, alias: string, value: Definition["using"][string]): unknown[] {
  if (Array.isArray(value)) return [alias, "abi", value];
  if (isContract(value)) return [alias, ...contractIdentity(value)];
  if (isStruct(value))
    return [alias, "struct", value.signature, value.declaredIn ? contractIdentity(value.declaredIn) : null];
  const child = sourceOf(value);
  if (!child)
    throw new Error(`${definition.signature}: .using({ ${alias} }) is neither an ABI, a contract, a struct nor a lens`);
  return [alias, "lens", definitionHash(child.definition), child.renames];
}

/** The hash of a definition's canonical source tree; see `lensKey`. */
function definitionHash(definition: Definition): Hex {
  const known = definitionHashes.get(definition);
  if (known) return known;
  if (hashing.has(definition)) throw new Error(`${definition.signature}: the lenses form a cycle`);
  hashing.add(definition);
  try {
    const tree = [
      KEY_FORMAT,
      definition.namespace,
      definition.signature,
      definition.strings,
      definition.substitutions.map(contractIdentity),
      Object.entries(definition.using).map(([alias, value]) => usingIdentity(definition, alias, value)),
    ];
    const hash = keccak256(stringToBytes(JSON.stringify(tree)));
    definitionHashes.set(definition, hash);
    return hash;
  } finally {
    hashing.delete(definition);
  }
}

/**
 * A lens's key: the first 16 bytes of the keccak256 of its canonical source tree, which the build writes
 * its artifact under and a call looks it up by. The tree is JSON of the key format, the namespace
 * (`scoped()`'s, or `""`), the signature (its whitespace collapsed), the template's raw strings, each substitution's `contract()` path and name, and
 * each `.using` entry in order: its alias and an ABI's JSON, a contract's path and name, a struct's
 * signature and the contract it is `.from()`, or a child's tree hash and renames. The lens's own renames
 * are hashed with its tree. `.sol` files aren't part of it: the runtime doesn't have them.
 */
export const lensKey = ({ definition, renames }: { definition: Definition; renames: readonly Rename[] }): string =>
  keccak256(stringToBytes(JSON.stringify([definitionHash(definition), renames]))).slice(0, 34);

/** A lens: called, it reads its artifact from `client.lenses`; `.rename` renames its slots. */
function sourceLens(definition: Definition, renames: readonly Rename[] = []): Lens {
  let key: string | undefined;
  const lens = async (
    client: LensClient & { lenses?: LensRegistry },
    parameters: LensParameters<AbiFunction, string>,
  ) => {
    key ??= lensKey({ definition, renames });
    const { namespace, functionName } = definition;
    const name = `${namespace && `${namespace} lens `}${functionName}(…)@${key}`;
    const lenses = client.lenses;
    if (lenses === undefined)
      throw new Error(
        `${name}: this client has no lenses. Extend it with the registry the lens build writes: client.extend(withLenses(lenses))`,
      );
    const artifact = lenses[key];
    if (artifact === undefined)
      throw new Error(
        `${name} isn't in this client's lenses: ${
          renames.length > 0
            ? "renamed lenses are built only when exported: `export const x = lens.rename(...)`"
            : namespace
              ? `add ${namespace}'s lens registry with withLenses(...)`
              : "run the lens build, or extend the client with withLenses(...)"
        }`,
      );
    return lensFromArtifact(artifact)(client, parameters);
  };
  return Object.assign(lens, {
    [DEFINITION]: definition,
    [RENAMES]: renames,
    rename: (rename: Rename) => sourceLens(definition, [...renames, rename]),
    using: () => {
      throw new Error(
        `${definition.signature}: .using declares what a view reads; rename a lens's slots with .rename({ ... })`,
      );
    },
  }) as unknown as Lens;
}

/** `view`, its lenses carrying `namespace`. */
function viewIn(namespace: string) {
  return function view<const written extends string>(written: written & CheckSignature<Collapse<written>>) {
    type signature = Collapse<written>;
    const signature = collapse(written);
    if (/[ (](memory|calldata|storage)[ )]/.test(signature))
      throw new Error(
        `view('${signature}'): drop the data location: lens signatures name types only, like 'legsOf(Key key) returns (Leg[])'`,
      );
    const [, functionName, inputType, inputName, outputType, outputName] =
      /^([A-Za-z_]\w*)\(([^\s,()]+) ([A-Za-z_]\w*)\) returns \(([^\s,()]+)(?: ([A-Za-z_]\w*))?\)$/.exec(signature) ??
      [];
    if (!functionName || !inputType || !inputName || !outputType)
      throw new Error(
        `view('${signature}'): a lens has one named input and one output, like 'sharesOf(address owner) returns (uint256)'`,
      );

    return {
      using: <const using extends Readonly<Record<string, Abi | ComposableLens | Struct | ContractSource>>>(
        using: using,
      ) =>
        function body(
          strings: TemplateStringsArray,
          ...substitutions: Substitution[]
        ): LensAbiFunction<signature, using> extends infer abiFunction extends AbiFunction
          ? [abiFunction] extends [never]
            ? "a struct the signature or a struct names isn't in .using"
            : unknown extends SoleParameterType<abiFunction, "inputs"> | SoleParameterType<abiFunction, "outputs">
              ? "a struct the signature or a struct names isn't in .using"
              : Lens<abiFunction, Slots<using>>
          : never {
          const misnamed = Object.keys(using).find((alias) => !IDENTIFIER_WITHOUT_DOLLAR.test(alias));
          if (misnamed !== undefined) throw new Error(`${signature}: .using({ ${misnamed} }) is not a name without $`);
          if (substitutions.some((value) => !isContract(value)))
            throw new Error(
              `${signature}: a \${} substitution is a contract() value; pass other values through .using({ ... })`,
            );
          const structs = new Map<string, Struct>();
          for (const [alias, value] of Object.entries(using)) {
            if (!isStruct(value)) continue;
            if (value.name !== alias) throw new Error(`${signature}: .using({ ${alias} }) names struct ${value.name}`);
            structs.set(alias, value);
          }
          const assertDeclared = (type: string, namedBy: string) => {
            if (!isElementary(type) && !structs.has(baseTypeOf(type)))
              throw new Error(`${signature}: struct ${baseTypeOf(type)}, which ${namedBy} names, isn't in .using`);
          };
          assertDeclared(inputType, "the signature");
          assertDeclared(outputType, "the signature");
          for (const struct of structs.values()) for (const [type] of struct.fields) assertDeclared(type, struct.name);
          try {
            parseAbiItem([
              ...[...structs.values()].map((struct) => struct.signature),
              `function ${functionName}(${inputType} ${inputName}) view returns (${outputType})`,
            ]);
          } catch (cause) {
            throw new Error(`${signature}: ${(cause as Error).message.split("\n")[0]}`, { cause });
          }
          const site: { stack?: string } = {};
          Error.captureStackTrace(site, body);
          return sourceLens({
            namespace,
            signature,
            functionName,
            inputName,
            inputType,
            outputType,
            outputName,
            using,
            strings: strings.raw,
            substitutions,
            get stack() {
              return site.stack ?? "";
            },
          }) as never;
        },
    };
  };
}

/**
 * Declares a lens: `'balancesOf(Key key) returns (Balances)'`, Solidity without the `function` and
 * `view` keywords, with exactly one named input and one output. `.using` names what the body reads: an
 * ABI or a `contract()` declares a slot, a contract the caller names by address; a lens is a child; a
 * `struct()` is declared for the signature and the body. The tagged template is the body: raw
 * Solidity, copied verbatim into the generated contract, where `${contract}` writes the contract's
 * name and imports its file.
 */
export const view = viewIn("");

/**
 * `view` for a package's lenses: `const view = scoped('@acme/pkg')`, once per module. Each lens it declares
 * carries the namespace in its key, so another package's registry, which can't hold that key, never answers
 * for it, even when the two lenses' sources are the same. Unscoped lenses have the namespace `""`.
 */
export function scoped(namespace: string): typeof view {
  if (typeof namespace !== "string" || namespace === "")
    throw new Error("scoped(namespace): name the package, like scoped('@acme/pkg')");
  return viewIn(namespace);
}
