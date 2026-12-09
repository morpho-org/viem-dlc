import fs from "node:fs";
import path from "node:path";

import type { Abi } from "viem";

import {
  type BuiltContract,
  baseOf,
  type ContractSource,
  type Definition,
  isContract,
  isElementary,
  isStruct,
  type LensSource,
  type Rename,
  type Struct,
  sourceOf,
} from "../lens.js";
import type { Artifact } from "../runtime.js";

import { compile, SOLC_RANGE, structsIn, toolchain } from "./compile.js";
import { interfaceOf } from "./interface.js";
import { advance, format, resolveContract, type Site, sitesOf } from "./site.js";

export type BuildOptions = {
  /** Where compiled artifacts are cached by content. Defaults to `node_modules/.cache/viem-dlc-solidity`. */
  cacheDir?: string;
  /** Compare with `outDir` instead of writing to it, and throw if anything there is stale or missing. */
  check?: boolean;
  /** The EVM version solc targets. Defaults to "cancun", which most chains run. */
  evmVersion?: string;
};

/** Every generated name contains `$`, which author names cannot. */
const CONTRACT = "$Lens";
const RUNTIME = "@morpho-org/viem-dlc/solidity";
/** How index.js lists the other files a build wrote, so the next build removes only those. */
const FILES = "// files: ";

const isAbi = (value: unknown): value is Abi => Array.isArray(value);

/** What a slot holds: an ABI, for a generated interface, or a contract value. */
type Slot = Abi | ContractSource;

/** A struct as Solidity declares it, its fields' types written by `typeOf`. */
const declaration = (struct: Struct, typeOf = (type: string) => type) =>
  `struct ${struct.name} { ${struct.fields.map(([type, field]) => `${typeOf(type)} ${field};`).join(" ")} }`;

/** An elementary type as solc writes it: `uint` is `uint256`. */
const canonical = (type: string) => type.replace(/^(u?int)(?=$|\[)/, (match) => `${match}256`);

/** A JSON value as the readonly literal type `as const` would give it. */
const literal = (value: unknown): string =>
  Array.isArray(value)
    ? `readonly [${value.map(literal).join(", ")}]`
    : typeof value === "object" && value !== null
      ? `{ ${Object.entries(value)
          .map(([key, field]) => `readonly ${JSON.stringify(key)}: ${literal(field)}`)
          .join("; ")} }`
      : JSON.stringify(value);

/** The readable Solidity of one root, the constructor's slots, and where each body landed in it. */
function emit(
  name: string,
  root: { definition: Definition; renames: readonly Rename[] },
  outDir: string,
  cacheDir: string,
) {
  const fail = (message: string) => new Error(`${name}: ${message}`);
  /** Each slot's name after `renames`, applied in order; each rename may only name slots it sees. */
  const renamed = (
    slots: Iterable<string>,
    renames: readonly Rename[],
    refusal: (from: string, to?: string) => string,
  ) => {
    const names = new Map([...slots].map((slot) => [slot, slot]));
    for (const rename of renames) {
      for (const [from, to] of Object.entries(rename))
        if (![...names.values()].includes(from)) throw fail(refusal(from, to));
      for (const [slot, current] of names) names.set(slot, rename[current] ?? current);
    }
    return names;
  };
  // Every contract the lens names, by name, to import from its file.
  const imports = new Map<string, string>();
  const importing = (imported: string, file: string) => {
    const known = imports.get(imported);
    if (known && known !== file)
      throw fail(
        `two contracts named ${imported}: ${path.relative(process.cwd(), known)} and ${path.relative(process.cwd(), file)}`,
      );
    imports.set(imported, file);
    return imported;
  };
  const named = (value: ContractSource) => {
    const { file, name: contract } = resolveContract(value);
    return importing(contract, file);
  };
  // A slot is the same contract as another when both name it, or both are ABIs declaring the same interface:
  // key order and unread items don't matter.
  const keyOf = (slot: Slot) => (isContract(slot) ? `contract ${named(slot)}` : interfaceOf("$I", slot));
  const merge = (slots: Map<string, Slot>, slot: string, value: Slot, where: string) => {
    const known = slots.get(slot);
    if (known && known !== value && keyOf(known) !== keyOf(value))
      throw fail(`slot ${slot} has two different ABIs in ${where}`);
    slots.set(slot, value);
  };

  /** Where a struct `.from()` a contract is declared: its file, canonical name and members. */
  const locate = (struct: Struct) => {
    if (!struct.declaredIn) return undefined;
    const { file, name: contract } = resolveContract(struct.declaredIn);
    const found = structsIn(file, cacheDir);
    const canonicalName = [`${contract}.${struct.name}`, struct.name].find((candidate) => found[candidate]);
    if (!canonicalName)
      throw fail(
        `struct ${struct.name} is declared neither in ${contract} nor at file level in ${path.relative(process.cwd(), file)}`,
      );
    return { file, contract, canonicalName, members: found[canonicalName]! };
  };

  // Each definition's slots by its own names, merged from its own slots and its children's.
  const slotsOf = new Map<Definition, Map<string, Slot>>();
  const structs = new Map<string, Struct>();
  const visiting = new Set<Definition>();
  const visit = (definition: Definition, trail: readonly string[]): Map<string, Slot> => {
    if (visiting.has(definition)) throw fail(`the lenses form a cycle: ${trail.join(" → ")}`);
    const known = slotsOf.get(definition);
    if (known) return known;
    visiting.add(definition);
    const { signature, using, substitutions } = definition;
    for (const value of substitutions) named(value);
    const slots = new Map<string, Slot>();
    for (const [alias, value] of Object.entries(using)) if (isAbi(value) || isContract(value)) slots.set(alias, value);
    for (const [alias, value] of Object.entries(using)) {
      if (isAbi(value) || isContract(value) || isStruct(value)) continue;
      const child = sourceOf(value);
      if (!child)
        throw fail(
          `.using({ ${alias} }) in ${signature} is neither an ABI, a contract nor a source lens. Compose source lenses, not #lenses.`,
        );
      const childSlots = visit(child.definition, [...trail, alias]);
      const names = renamed(
        childSlots.keys(),
        child.renames,
        (from, to) =>
          `${alias}.using({ ${from}: '${to}' }) in ${signature} renames a slot ${child.definition.signature} doesn't have`,
      );
      for (const [slot, value] of childSlots) merge(slots, names.get(slot)!, value, signature);
    }
    for (const struct of Object.values(using).filter(isStruct)) {
      const known = structs.get(struct.name);
      if (known && declaration(known) !== declaration(struct))
        throw fail(`struct ${struct.name} has two layouts: ${declaration(known)} and ${declaration(struct)}`);
      const [one, other] = [known && locate(known), locate(struct)];
      if (known && (one?.file !== other?.file || one?.canonicalName !== other?.canonicalName))
        throw fail(
          `struct ${struct.name} means both ${[one, other].map((at) => (at ? at.canonicalName : "the lens's own")).join(" and ")} in ${path.relative(process.cwd(), (one ?? other)!.file)}: a lens can use only one struct of a name`,
        );
      structs.set(struct.name, struct);
    }
    visiting.delete(definition);
    slotsOf.set(definition, slots);
    return slots;
  };

  const rootSlots = new Map<string, Slot>();
  const own = visit(root.definition, [name]);
  const rootNames = renamed(
    own.keys(),
    root.renames,
    (from) => `.using({ ${from} }) renames a slot ${root.definition.signature} doesn't have`,
  );
  for (const [slot, value] of own) merge(rootSlots, rootNames.get(slot)!, value, name);
  const slots = [...rootSlots.keys()].sort();
  // One interface per distinct slot ABI.
  const interfaces = new Map<string, { id: string; abi: Abi }>();
  for (const abi of slots.map((slot) => rootSlots.get(slot)!).filter(isAbi))
    if (!interfaces.has(keyOf(abi))) interfaces.set(keyOf(abi), { id: `$I${interfaces.size}`, abi });
  const typeOf = (value: Slot) => (isContract(value) ? named(value) : interfaces.get(keyOf(value))!.id);
  const slotType = (slot: string) => typeOf(rootSlots.get(slot)!);

  // A struct `.from()` a contract is that file's declaration, imported and named as Solidity names it
  // (`IMarkets.Market` or `Flow`), once its layout matches the one the lens wrote.
  const solidityName = new Map([...structs.keys()].map((struct) => [struct, struct]));
  const declared = [...structs.values()].flatMap((struct) => {
    const found = locate(struct);
    if (!found) return [];
    importing(found.canonicalName.includes(".") ? found.contract : struct.name, found.file);
    solidityName.set(struct.name, found.canonicalName);
    return [{ struct, ...found }];
  });
  /** A type as the generated Solidity writes it: a struct by the name it has there. */
  const solidityType = (type: string) =>
    isElementary(type) ? type : type.replace(baseOf(type), solidityName.get(baseOf(type))!);
  for (const { struct, file, canonicalName, members } of declared) {
    const expected = struct.fields.map(([type, field]) => {
      const base = baseOf(type);
      if (isElementary(type)) return [field, canonical(type)];
      const identity = structs.get(base)!.declaredIn ? solidityName.get(base) : `${base} (declared by the lens)`;
      return [field, `struct ${identity}${type.slice(base.length)}`];
    });
    if (JSON.stringify(expected) !== JSON.stringify(members))
      throw fail(
        `${declaration(struct)} differs from struct ${canonicalName} { ${members.map(([field, type]) => `${type} ${field};`).join(" ")} } in ${path.relative(process.cwd(), file)}`,
      );
  }
  /** A parameter's type, with `memory` where it needs a location. */
  const located = (type: string) =>
    isElementary(type) && !/^(bytes|string)$|\]$/.test(type) ? type : `${solidityType(type)} memory`;

  // One helper per definition and binding of its slots to the root's, children first.
  const helpers = new Map<string, string>();
  const ids = new Map<Definition, number>();
  const functions: { helper: string; definition: Definition; aliases: string[] }[] = [];
  const helperOf = (definition: Definition, binding: ReadonlyMap<string, string>): string => {
    if (!ids.has(definition)) ids.set(definition, ids.size);
    const key = JSON.stringify([ids.get(definition), [...binding]]);
    const known = helpers.get(key);
    if (known) return known;
    const aliases = Object.entries(definition.using).map(([alias, value]) => {
      if (isStruct(value)) return "";
      if (isAbi(value) || isContract(value))
        return `\n    ${slotType(binding.get(alias)!)} ${alias} = slot$${binding.get(alias)};`;
      const child = sourceOf(value)!;
      const names = renamed(slotsOf.get(child.definition)!.keys(), child.renames, () => "checked by visit");
      const childBinding = new Map([...names].map(([slot, name]) => [slot, binding.get(name)!]));
      const helper = helperOf(child.definition, childBinding);
      const { input, output } = child.definition;
      return `\n    function (${located(input)}) internal view returns (${located(output)}) ${alias} = ${helper};`;
    });
    const base = `${definition.name}$`;
    let helper = base;
    for (let n = 1; [...helpers.values()].includes(helper); n++) helper = `${base}${n}`;
    helpers.set(key, helper);
    functions.push({ helper, definition, aliases });
    return helper;
  };
  const top = helperOf(root.definition, rootNames);
  const { name: entry, param, input, output, returned } = root.definition;

  const importsByFile = new Map<string, string[]>();
  for (const [contract, file] of imports) importsByFile.set(file, [...(importsByFile.get(file) ?? []), contract]);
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
    `contract ${CONTRACT} {`,
    ...[...structs.values()]
      .filter((struct) => !struct.declaredIn)
      .map((struct) => `  ${declaration(struct, solidityType)}`),
    ...slots.map((slot) => `  ${slotType(slot)} private immutable slot$${slot};`),
    "",
    `  constructor(${slots.map((slot) => `${slotType(slot)} ${slot}`).join(", ")}) {`,
    ...slots.map((slot) => `    slot$${slot} = ${slot};`),
    "  }",
    "",
    `  function ${entry}(${located(input)} ${param}) external view returns (${located(output)}${returned ? ` ${returned}` : ""}) {`,
    `    return ${top}(${param});`,
    "  }",
  ].join("\n");

  const bodies: { start: number; text: string; site: Site | undefined }[] = [];
  for (const { helper, definition, aliases } of functions) {
    const sites = sitesOf(definition);
    solidity += `\n\n  // ${definition.signature}${sites[0] ? ` at ${format(sites[0], outDir)}` : ""}`;
    solidity += `\n  function ${helper}(${located(definition.input)} ${definition.param}) internal view returns (${located(definition.output)}${definition.returned ? ` ${definition.returned}` : ""}) {${aliases.join("")}`;
    definition.strings.forEach((text, i) => {
      bodies.push({ start: Buffer.byteLength(solidity), text, site: sites[i] });
      solidity += text;
      const substitution = definition.substitutions[i];
      if (substitution) solidity += named(substitution);
    });
    solidity += "\n  }";
  }
  solidity += "\n}\n";
  return { solidity, slots, bodies };
}

/**
 * Builds the lenses `lenses` exports into `outDir`, `lenses` being a module namespace: every export
 * must be a lens or a contract, and each is a root. With `source`, the module's file, it also writes
 * `source.d.cts`, which maps that module to its built types. `buildLenses` imports the module and calls
 * this; tests call it with ad hoc namespaces. Per root it writes a readable `<name>.sol` and its compiled
 * `<name>.json`, and for all of them an `index.js` and `index.d.ts` to point `#lenses` at. It
 * removes the files the last build wrote for lenses that are gone.
 *
 * With `check`, it writes nothing to `outDir`: it compares what it would write with what is
 * there, and throws listing the files that are stale, missing or left from a removed lens.
 */
export function buildNamespace<const lenses extends Readonly<Record<string, LensSource | ContractSource>>>(
  lenses: lenses,
  outDir: string,
  {
    cacheDir = path.resolve("node_modules", ".cache", "viem-dlc-solidity"),
    check = false,
    evmVersion,
  }: BuildOptions = {},
  source?: string,
): { [name in keyof lenses]: lenses[name] extends ContractSource ? BuiltContract : Artifact } {
  const others = Object.keys(lenses).filter((name) => !sourceOf(lenses[name]) && !isContract(lenses[name]));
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
        .find((line) => line.startsWith(FILES))
    : undefined;
  const previous: string[] = listed ? JSON.parse(listed.slice(FILES.length)) : [];
  if (!check) fs.mkdirSync(outDir, { recursive: true });

  // Every lens and contract compiles in one solc pass, over source units named by absolute path.
  const files = new Map<string, string>();
  const sources: Record<string, string> = {};
  const targets: { root: string; file: string; name: string }[] = [];
  const units = new Map<string, { root: string; bodies: ReturnType<typeof emit>["bodies"] }>();
  const lensSlots = new Map<string, readonly string[]>();
  for (const [root, value] of Object.entries(lenses)) {
    if (root === "default") throw new Error("default: export each lens by name");
    if (isContract(value)) {
      const { file, name } = resolveContract(value);
      if (!fs.existsSync(file)) throw new Error(`${root}: cannot read ${path.relative(process.cwd(), file)}`);
      sources[file] = fs.readFileSync(file, "utf8");
      targets.push({ root, file, name });
      continue;
    }
    const { solidity, slots, bodies } = emit(root, sourceOf(value)!, outDir, cacheDir);
    const file = path.resolve(outDir, `${root}.sol`);
    files.set(`${root}.sol`, solidity);
    // Written before compiling, so a lens solc rejects can be read.
    if (!check) fs.writeFileSync(file, solidity);
    sources[file] = solidity;
    targets.push({ root, file, name: CONTRACT });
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

  const artifacts: Record<string, Artifact | BuiltContract> = {};
  const declarations: string[] = [];
  const exports: string[] = [];
  for (const { root, file, name } of targets) {
    const { abi, bytecode, deployedBytecode } = result.compiled[`${file}:${name}`]!;
    const slots = lensSlots.get(root);
    if (slots) {
      artifacts[root] = { abi, bytecode, slots };
      const slot = slots.map((slot) => JSON.stringify(slot)).join(" | ") || "never";
      declarations.push(
        `export declare const ${root}: $Lens<${literal(abi.find((item) => item.type === "function"))}, ${slot}>;`,
      );
      exports.push(`export const ${root} = $compiled(${JSON.stringify(artifacts[root])});`);
    } else {
      artifacts[root] = { abi, bytecode, deployedBytecode };
      declarations.push(
        `export declare const ${root}: { readonly abi: ${literal(abi)}; readonly bytecode: $Hex; readonly deployedBytecode: $Hex };`,
      );
      exports.push(`export const ${root} = ${JSON.stringify(artifacts[root])};`);
    }
    files.set(`${root}.json`, `${JSON.stringify(artifacts[root], null, 2)}\n`);
  }
  const built = artifacts as { [name in keyof lenses]: lenses[name] extends ContractSource ? BuiltContract : Artifact };

  const header = "// Generated by buildLenses. Do not edit.";
  if (source !== undefined) {
    const relative = path
      .relative(outDir, source)
      .split(path.sep)
      .join("/")
      .replace(/\.([mc]?)tsx?$/, ".$1js");
    files.set(
      "source.d.cts",
      [
        header,
        "// What #lenses is under the lens-source condition: the built types of the lenses module, before any build.",
        `import type { Built as $Built } from "${RUNTIME}" with { "resolution-mode": "import" };`,
        "",
        `import type * as lenses from "${relative.startsWith(".") ? relative : `./${relative}`}" with { "resolution-mode": "import" };`,
        "",
        "declare const built: $Built<typeof lenses>;",
        "export = built;",
        "",
      ].join("\n"),
    );
  }
  files.set(
    "index.js",
    [
      header,
      `${FILES}${JSON.stringify([...files.keys()])}`,
      `import { compiled as $compiled } from "${RUNTIME}";`,
      "",
      ...exports,
      "",
    ].join("\n"),
  );
  files.set(
    "index.d.ts",
    [
      header,
      'import type { Hex as $Hex } from "viem";',
      `import type { Lens as $Lens } from "${RUNTIME}";`,
      "",
      ...declarations,
      "",
    ].join("\n"),
  );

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
