import fs from "node:fs";
import path from "node:path";

import type { Abi } from "viem";

import {
  type BuiltContract,
  baseTypeOf,
  type ComposableLens,
  type ContractSource,
  type Definition,
  isContract,
  isElementary,
  isPackagePath,
  isStruct,
  lensKey,
  type Rename,
  type Struct,
  type StructField,
  sourceOf,
} from "../lens.js";
import type { LensArtifact } from "../runtime.js";

import { compile, SOLC_RANGE, structsIn, toolchain } from "./compile.js";
import { interfaceOf } from "./interface.js";
import { advance, caller, format, resolveContract, type Site, sitesOf } from "./site.js";

export type BuildOptions = {
  /** Where compiled artifacts are cached by content. Defaults to `node_modules/.cache/viem-dlc-solidity`. */
  cacheDir?: string;
  /** Compare with `outDir` instead of writing to it, and throw if anything there is stale or missing. */
  check?: boolean;
  /** The EVM version solc targets. Defaults to "cancun", which most chains run. */
  evmVersion?: string;
  /**
   * A package's namespace: a lens that reaches a relative or filesystem `contract()`, whose source its key
   * can't see, must be `scoped()` to it, and a lens of another namespace is refused. Without it, lenses of
   * any namespace build.
   */
  namespace?: string;
};

/** Every generated name contains `$`, which author names cannot. */
const LENS_CONTRACT = "$Lens";
const RUNTIME_PACKAGE = "@morpho-org/viem-dlc/solidity";
/** How index.js lists the other files a build wrote, so the next build removes only those. */
const FILE_LIST_PREFIX = "// buildLenses files: ";

const isAbi = (value: unknown): value is Abi => Array.isArray(value);

/** What a slot holds: an ABI, for a generated interface, or a contract value. */
type SlotSource = Abi | ContractSource;

/** A struct as Solidity declares it, its fields' types written by `typeOf`. */
const declaration = (struct: Struct, typeOf = (type: string) => type) =>
  `struct ${struct.name} { ${struct.fields.map(([type, name]) => `${typeOf(type)} ${name};`).join(" ")} }`;

/** An elementary type as solc writes it: `uint` is `uint256`. */
const canonical = (type: string) => type.replace(/^(u?int)(?=$|\[)/, (match) => `${match}256`);

/** A JSON value as the readonly literal type `as const` would give it. */
const asConstType = (value: unknown): string =>
  Array.isArray(value)
    ? `readonly [${value.map(asConstType).join(", ")}]`
    : typeof value === "object" && value !== null
      ? `{ ${Object.entries(value)
          .map(([key, field]) => `readonly ${JSON.stringify(key)}: ${asConstType(field)}`)
          .join("; ")} }`
      : JSON.stringify(value);

/**
 * A `contract()` with a relative or filesystem path that `definition` reaches, as a slot, a substitution or
 * a `.from()` struct, itself or through an unscoped child: its key can't tell that file's source from
 * another's of the same path. A package specifier names its package, and a scoped child keys its own.
 */
function unkeyedContract(definition: Definition, seen = new Set<Definition>()): ContractSource | undefined {
  if (seen.has(definition)) return undefined;
  seen.add(definition);
  const values = Object.values(definition.using);
  const contracts = [
    ...definition.substitutions,
    ...values.flatMap((value) =>
      isContract(value) ? [value] : !isAbi(value) && isStruct(value) && value.declaredIn ? [value.declaredIn] : [],
    ),
  ];
  const own = contracts.find((contract) => !isPackagePath(contract.path));
  if (own) return own;
  for (const value of values) {
    const child = sourceOf(value);
    const found = child?.definition.namespace === "" ? unkeyedContract(child.definition, seen) : undefined;
    if (found) return found;
  }
  return undefined;
}

/** The readable Solidity of one root, the constructor's slots, and where each body landed in it. */
function emit(
  name: string,
  rootSource: { definition: Definition; renames: readonly Rename[] },
  outDir: string,
  cacheDir: string,
) {
  const lensError = (message: string) => new Error(`${name}: ${message}`);
  /** Each slot's name after `renames`, applied in order; each rename may only name slots it sees. */
  const applyRenames = (
    slots: Iterable<string>,
    renames: readonly Rename[],
    unknownSlotMessage: (from: string, to?: string) => string,
  ) => {
    const names = new Map([...slots].map((slot) => [slot, slot]));
    for (const rename of renames) {
      for (const [from, to] of Object.entries(rename))
        if (![...names.values()].includes(from)) throw lensError(unknownSlotMessage(from, to));
      for (const [slot, current] of names) names.set(slot, rename[current] ?? current);
    }
    return names;
  };
  const contractFileByName = new Map<string, string>();
  const addImport = (imported: string, file: string) => {
    const known = contractFileByName.get(imported);
    if (known && known !== file)
      throw lensError(
        `two contracts named ${imported}: ${path.relative(process.cwd(), known)} and ${path.relative(process.cwd(), file)}`,
      );
    contractFileByName.set(imported, file);
    return imported;
  };
  const importContract = (value: ContractSource) => {
    const { file, name: contract } = resolveContract(value);
    return addImport(contract, file);
  };
  // A slot is the same contract as another when both name it, or both are ABIs declaring the same interface:
  // key order and unread items don't matter.
  const slotIdentity = (slot: SlotSource) =>
    isContract(slot) ? `contract ${importContract(slot)}` : interfaceOf("$I", slot);
  const mergeSlot = (slots: Map<string, SlotSource>, slot: string, value: SlotSource, where: string) => {
    const known = slots.get(slot);
    if (known && known !== value && slotIdentity(known) !== slotIdentity(value))
      throw lensError(`slot ${slot} has two different ABIs in ${where}`);
    slots.set(slot, value);
  };

  /** Where a struct `.from()` a contract is declared: its file, canonical name and members. */
  const locateStruct = (struct: Struct) => {
    if (!struct.declaredIn) return undefined;
    const { file, name: contract } = resolveContract(struct.declaredIn);
    const fileStructs = structsIn(file, cacheDir);
    const canonicalName = [`${contract}.${struct.name}`, struct.name].find((candidate) => fileStructs[candidate]);
    if (!canonicalName)
      throw lensError(
        `struct ${struct.name} is declared neither in ${contract} nor at file level in ${path.relative(process.cwd(), file)}`,
      );
    return { file, contract, canonicalName, members: fileStructs[canonicalName]! };
  };

  // Each definition's slots by its own names, merged from its own slots and its children's.
  const slotsByDefinition = new Map<Definition, Map<string, SlotSource>>();
  const structs = new Map<string, Struct>();
  const visiting = new Set<Definition>();
  const collectSlots = (definition: Definition, trail: readonly string[]): Map<string, SlotSource> => {
    if (visiting.has(definition)) throw lensError(`the lenses form a cycle: ${trail.join(" → ")}`);
    const known = slotsByDefinition.get(definition);
    if (known) return known;
    visiting.add(definition);
    const { signature, using, substitutions } = definition;
    for (const value of substitutions) importContract(value);
    const slots = new Map<string, SlotSource>();
    for (const [alias, value] of Object.entries(using)) if (isAbi(value) || isContract(value)) slots.set(alias, value);
    for (const [alias, value] of Object.entries(using)) {
      if (isAbi(value) || isContract(value) || isStruct(value)) continue;
      const child = sourceOf(value);
      if (!child)
        throw lensError(`.using({ ${alias} }) in ${signature} is neither an ABI, a contract, a struct nor a lens`);
      const childSlots = collectSlots(child.definition, [...trail, alias]);
      const names = applyRenames(
        childSlots.keys(),
        child.renames,
        (from, to) =>
          `${alias}.rename({ ${from}: '${to}' }) in ${signature} renames a slot ${child.definition.signature} doesn't have`,
      );
      for (const [slot, value] of childSlots) mergeSlot(slots, names.get(slot)!, value, signature);
    }
    for (const struct of Object.values(using).filter(isStruct)) {
      const known = structs.get(struct.name);
      if (known && declaration(known) !== declaration(struct))
        throw lensError(`struct ${struct.name} has two layouts: ${declaration(known)} and ${declaration(struct)}`);
      const [one, other] = [known && locateStruct(known), locateStruct(struct)];
      if (known && (one?.file !== other?.file || one?.canonicalName !== other?.canonicalName))
        throw lensError(
          `struct ${struct.name} means both ${[one, other].map((at) => (at ? at.canonicalName : "the lens's own")).join(" and ")} in ${path.relative(process.cwd(), (one ?? other)!.file)}: a lens can use only one struct of a name`,
        );
      structs.set(struct.name, struct);
    }
    visiting.delete(definition);
    slotsByDefinition.set(definition, slots);
    return slots;
  };

  const rootSlots = new Map<string, SlotSource>();
  const rootOwnSlots = collectSlots(rootSource.definition, [name]);
  const rootBinding = applyRenames(
    rootOwnSlots.keys(),
    rootSource.renames,
    (from) => `.rename({ ${from} }) renames a slot ${rootSource.definition.signature} doesn't have`,
  );
  for (const [slot, value] of rootOwnSlots) mergeSlot(rootSlots, rootBinding.get(slot)!, value, name);
  const slots = [...rootSlots.keys()].sort();
  // One interface per distinct slot ABI, named after the first slot holding it.
  const interfaces = new Map<string, { id: string; abi: Abi }>();
  for (const slot of slots) {
    const abi = rootSlots.get(slot)!;
    if (isAbi(abi) && !interfaces.has(slotIdentity(abi))) interfaces.set(slotIdentity(abi), { id: `I$${slot}`, abi });
  }
  const slotSourceType = (value: SlotSource) =>
    isContract(value) ? importContract(value) : interfaces.get(slotIdentity(value))!.id;
  const slotType = (slot: string) => slotSourceType(rootSlots.get(slot)!);

  // A struct `.from()` a contract is that file's declaration, imported and named as Solidity names it
  // (`IMarkets.Market` or `Flow`), once its layout matches the one the lens wrote.
  const structSolidityName = new Map([...structs.keys()].map((struct) => [struct, struct]));
  const declaredStructs = [...structs.values()].flatMap((struct) => {
    const declared = locateStruct(struct);
    if (!declared) return [];
    addImport(declared.canonicalName.includes(".") ? declared.contract : struct.name, declared.file);
    structSolidityName.set(struct.name, declared.canonicalName);
    return [{ struct, ...declared }];
  });
  /** A type as the generated Solidity writes it: a struct by the name it has there. */
  const solidityType = (type: string) =>
    isElementary(type) ? type : type.replace(baseTypeOf(type), structSolidityName.get(baseTypeOf(type))!);
  for (const { struct, file, canonicalName, members } of declaredStructs) {
    const expected = struct.fields.map(([type, name]): StructField => {
      const base = baseTypeOf(type);
      if (isElementary(type)) return [canonical(type), name];
      const identity = structs.get(base)!.declaredIn ? structSolidityName.get(base) : `${base} (declared by the lens)`;
      return [`struct ${identity}${type.slice(base.length)}`, name];
    });
    if (JSON.stringify(expected) !== JSON.stringify(members))
      throw lensError(
        `${declaration(struct)} differs from struct ${canonicalName} { ${members.map(([type, name]) => `${type} ${name};`).join(" ")} } in ${path.relative(process.cwd(), file)}`,
      );
  }
  /** A parameter's type, with `memory` where it needs a location. */
  const withDataLocation = (type: string) =>
    isElementary(type) && !/^(bytes|string)$|\]$/.test(type) ? type : `${solidityType(type)} memory`;

  // One helper per definition and binding of its slots to the root's, children first.
  const helperNames = new Map<string, string>();
  const ids = new Map<Definition, number>();
  const helperFunctions: { helper: string; definition: Definition; localDeclarations: string[] }[] = [];
  const helperOf = (definition: Definition, binding: ReadonlyMap<string, string>): string => {
    if (!ids.has(definition)) ids.set(definition, ids.size);
    const key = JSON.stringify([ids.get(definition), [...binding]]);
    const known = helperNames.get(key);
    if (known) return known;
    const localDeclarations = Object.entries(definition.using).map(([alias, value]) => {
      if (isStruct(value)) return "";
      if (isAbi(value) || isContract(value))
        return `\n    ${slotType(binding.get(alias)!)} ${alias} = slot$${binding.get(alias)};`;
      const child = sourceOf(value)!;
      const names = applyRenames(
        slotsByDefinition.get(child.definition)!.keys(),
        child.renames,
        () => "checked by collectSlots",
      );
      const childBinding = new Map([...names].map(([slot, name]) => [slot, binding.get(name)!]));
      const helper = helperOf(child.definition, childBinding);
      const { inputType, outputType } = child.definition;
      return `\n    function (${withDataLocation(inputType)}) internal view returns (${withDataLocation(outputType)}) ${alias} = ${helper};`;
    });
    const base = `${definition.functionName}$`;
    let helper = base;
    for (let n = 1; [...helperNames.values()].includes(helper); n++) helper = `${base}${n}`;
    helperNames.set(key, helper);
    helperFunctions.push({ helper, definition, localDeclarations });
    return helper;
  };
  const rootHelper = helperOf(rootSource.definition, rootBinding);
  const { functionName, inputName, inputType, outputType, outputName } = rootSource.definition;

  const importsByFile = new Map<string, string[]>();
  for (const [contract, file] of contractFileByName)
    importsByFile.set(file, [...(importsByFile.get(file) ?? []), contract]);
  let solidity = [
    "// SPDX-License-Identifier: UNLICENSED",
    `// Generated by buildLenses from \`${name}\` for solc ${toolchain.version()}. Do not edit.`,
    `pragma solidity ${SOLC_RANGE};`,
    "",
    ...[...importsByFile].map(([file, contracts]) => {
      const relative = path.relative(outDir, file).split(path.sep).join("/");
      return `import {${contracts.join(", ")}} from "${relative.startsWith(".") ? relative : `./${relative}`}";`;
    }),
    ...(importsByFile.size > 0 ? [""] : []),
    ...[...interfaces.values()].map(({ id, abi }) => `${interfaceOf(id, abi)}\n`),
    `contract ${LENS_CONTRACT} {`,
    ...[...structs.values()]
      .filter((struct) => !struct.declaredIn)
      .map((struct) => `  ${declaration(struct, solidityType)}`),
    ...slots.map((slot) => `  ${slotType(slot)} private immutable slot$${slot};`),
    "",
    `  constructor(${slots.map((slot) => `${slotType(slot)} ${slot}`).join(", ")}) {`,
    ...slots.map((slot) => `    slot$${slot} = ${slot};`),
    "  }",
    "",
    `  function ${functionName}(${withDataLocation(inputType)} ${inputName}) external view returns (${withDataLocation(outputType)}${outputName ? ` ${outputName}` : ""}) {`,
    `    return ${rootHelper}(${inputName});`,
    "  }",
  ].join("\n");

  const bodies: { start: number; text: string; site: Site | undefined }[] = [];
  for (const { helper, definition, localDeclarations } of helperFunctions) {
    const sites = sitesOf(definition);
    solidity += `\n\n  // ${definition.signature}${sites[0] ? ` at ${format(sites[0], outDir)}` : ""}`;
    solidity += `\n  function ${helper}(${withDataLocation(definition.inputType)} ${definition.inputName}) internal view returns (${withDataLocation(definition.outputType)}${definition.outputName ? ` ${definition.outputName}` : ""}) {${localDeclarations.join("")}`;
    definition.strings.forEach((text, i) => {
      bodies.push({ start: Buffer.byteLength(solidity), text, site: sites[i] });
      solidity += text;
      const substitution = definition.substitutions[i];
      if (substitution) solidity += importContract(substitution);
    });
    solidity += "\n  }";
  }
  solidity += "\n}\n";
  return { solidity, slots, bodies };
}

/**
 * Builds the lenses `moduleExports` exports into `outDir`, `moduleExports` being a module namespace: every export
 * must be a lens or a contract, and each is a root. `buildLenses` imports the module and calls this; tests call
 * it with ad hoc namespaces. Per root it writes a readable `<name>.sol` and its compiled `<name>.json`; for the
 * lenses, a registry `lenses.js` and `lenses.d.ts` of each artifact by its key, for `withLenses`; and for the
 * contracts, an `index.js` and `index.d.ts`. It removes the files the last build wrote for roots that are gone.
 *
 * With `check`, it writes nothing to `outDir`: it compares what it would write with what is
 * there, and throws listing the files that are stale, missing or left from a removed lens.
 */
export function buildNamespace<const moduleExports extends Readonly<Record<string, ComposableLens | ContractSource>>>(
  moduleExports: moduleExports,
  outDir: string,
  {
    cacheDir = path.resolve("node_modules", ".cache", "viem-dlc-solidity"),
    check = false,
    evmVersion,
    namespace,
  }: BuildOptions = {},
): { [name in keyof moduleExports]: moduleExports[name] extends ContractSource ? BuiltContract : LensArtifact } {
  const others = Object.keys(moduleExports).filter(
    (name) => !sourceOf(moduleExports[name]) && !isContract(moduleExports[name]),
  );
  if (others.length > 0)
    throw new Error(
      `the lenses module exports lenses and contracts only, and these exports aren't: ${others.join(", ")}`,
    );
  // The files the last build wrote, as its index.js lists them: only those may be removed.
  const index = path.join(outDir, "index.js");
  const listed = fs.existsSync(index)
    ? fs
        .readFileSync(index, "utf8")
        .split("\n")
        .find((line) => line.startsWith(FILE_LIST_PREFIX))
    : undefined;
  const previous: string[] = listed ? JSON.parse(listed.slice(FILE_LIST_PREFIX.length)) : [];
  if (!check) fs.mkdirSync(outDir, { recursive: true });

  // Every lens and contract compiles in one solc pass, over source units named by absolute path.
  const files = new Map<string, string>();
  const sources: Record<string, string> = {};
  const targets: { root: string; file: string; name: string }[] = [];
  const units = new Map<string, { root: string; bodies: ReturnType<typeof emit>["bodies"] }>();
  const lensSlots = new Map<string, readonly string[]>();
  for (const [root, value] of Object.entries(moduleExports)) {
    if (root === "default") throw new Error("default: export each lens by name");
    if (isContract(value)) {
      const { file, name } = resolveContract(value);
      if (!fs.existsSync(file)) throw new Error(`${root}: cannot read ${path.relative(process.cwd(), file)}`);
      sources[file] = fs.readFileSync(file, "utf8");
      targets.push({ root, file, name });
      continue;
    }
    const source = sourceOf(value)!;
    const scope = source.definition.namespace;
    const unkeyed = namespace !== undefined && scope === "" ? unkeyedContract(source.definition) : undefined;
    if (namespace !== undefined && scope !== namespace && (scope !== "" || unkeyed)) {
      const site = caller(source.definition.stack);
      throw new Error(
        `${site ? `${format(site, process.cwd())}: ` : ""}${
          unkeyed
            ? `${root} reaches contract('${unkeyed.path}'), whose source isn't part of its key`
            : `${root} is scoped to ${scope}, and this build's namespace is ${namespace}`
        }: declare it with scoped('${namespace}')`,
      );
    }
    const { solidity, slots, bodies } = emit(root, source, outDir, cacheDir);
    const file = path.resolve(outDir, `${root}.sol`);
    files.set(`${root}.sol`, solidity);
    // Written before compiling, so a lens solc rejects can be read.
    if (!check) fs.writeFileSync(file, solidity);
    sources[file] = solidity;
    targets.push({ root, file, name: LENS_CONTRACT });
    units.set(file, { root, bodies });
    lensSlots.set(root, slots);
  }

  const result = compile(sources, targets, { cacheDir, evmVersion });
  if ("errors" in result) {
    const owners = new Set<string>();
    const lines = result.errors.map(({ sourceLocation, type, message }) => {
      const unit = sourceLocation && units.get(sourceLocation.file);
      owners.add(unit?.root ?? (sourceLocation ? path.relative(process.cwd(), sourceLocation.file) : "solc"));
      if (!sourceLocation || sourceLocation.start < 0) return `  ${type}: ${message}`;
      const { file, start } = sourceLocation;
      const body = unit?.bodies.find(
        (body) => body.start <= start && start < body.start + Buffer.byteLength(body.text),
      );
      const site = body?.site
        ? advance(body.site, body.text, start - body.start)
        : advance({ file, line: 1, column: 1 }, result.sources[file] ?? "", start);
      return `  ${format(site, process.cwd())}: ${type}: ${message}`;
    });
    throw new Error(`${[...owners].join(", ")}: solc rejected the lens\n${lines.join("\n")}`);
  }

  const artifacts: Record<string, LensArtifact | BuiltContract> = {};
  const dtsDeclarations: string[] = [];
  const jsExports: string[] = [];
  const registry = new Map<string, { roots: string[]; artifact: LensArtifact }>();
  for (const { root, file, name } of targets) {
    const { abi, bytecode, deployedBytecode } = result.compiled[`${file}:${name}`]!;
    const slots = lensSlots.get(root);
    if (slots) {
      const scope = sourceOf(moduleExports[root])!.definition.namespace;
      const artifact: LensArtifact = { abi, bytecode, slots, ...(scope && { namespace: scope }) };
      artifacts[root] = artifact;
      const key = lensKey(sourceOf(moduleExports[root])!);
      const known = registry.get(key);
      if (known && JSON.stringify(known.artifact) !== JSON.stringify(artifact))
        throw new Error(
          `${known.roots[0]} and ${root} have one source, so one key, but compile differently: their contract() paths name different files. Change one of them`,
        );
      if (known) known.roots.push(root);
      else registry.set(key, { roots: [root], artifact });
    } else {
      artifacts[root] = { abi, bytecode, deployedBytecode };
      dtsDeclarations.push(
        `export declare const ${root}: { readonly abi: ${asConstType(abi)}; readonly bytecode: $Hex; readonly deployedBytecode: $Hex };`,
      );
      jsExports.push(`export const ${root} = ${JSON.stringify(artifacts[root])};`);
    }
    files.set(`${root}.json`, `${JSON.stringify(artifacts[root], null, 2)}\n`);
  }
  const built = artifacts as {
    [name in keyof moduleExports]: moduleExports[name] extends ContractSource ? BuiltContract : LensArtifact;
  };

  const header = "// Generated by buildLenses. Do not edit.";
  files.set(
    "lenses.js",
    [
      header,
      "// Each lens's artifact by its key: extend a client with it, client.extend(withLenses(lenses)).",
      `// Namespaces: ${[...new Set([...registry.values()].map(({ artifact }) => artifact.namespace ?? '""'))].join(", ") || "none"}.`,
      "export const lenses = {",
      ...[...registry].map(
        ([key, { roots, artifact }]) =>
          `  // ${roots.join(", ")}\n  ${JSON.stringify(key)}: ${JSON.stringify(artifact)},`,
      ),
      "};",
      "",
    ].join("\n"),
  );
  files.set(
    "lenses.d.ts",
    [
      header,
      `import type { LensRegistry } from "${RUNTIME_PACKAGE}";`,
      "",
      "export declare const lenses: LensRegistry;",
      "",
    ].join("\n"),
  );
  files.set(
    "index.js",
    [header, `${FILE_LIST_PREFIX}${JSON.stringify([...files.keys()])}`, "", ...jsExports, ""].join("\n"),
  );
  files.set("index.d.ts", [header, 'import type { Hex as $Hex } from "viem";', "", ...dtsDeclarations, ""].join("\n"));

  const extra = previous
    .filter((name) => !files.has(name))
    .map((name) => path.join(outDir, name))
    .filter((file) => fs.existsSync(file));
  if (!check) {
    for (const [name, text] of files) fs.writeFileSync(path.join(outDir, name), text);
    for (const file of extra) fs.rmSync(file);
    return built;
  }
  const problems = [...files].flatMap(([name, text]) => {
    const file = path.join(outDir, name);
    if (!fs.existsSync(file)) return [`  missing: ${file}`];
    return fs.readFileSync(file, "utf8") === text ? [] : [`  stale: ${file}`];
  });
  problems.push(...extra.map((file) => `  extra: ${file}`));
  if (problems.length > 0)
    throw new Error(`the lenses in ${outDir} are out of date; build them again:\n${problems.join("\n")}`);
  return built;
}
