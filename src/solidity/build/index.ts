import fs from "node:fs";
import path from "node:path";

import type { Abi } from "viem";

import { type Definition, type LensSource, type Output, type Rename, sourceOf } from "../lens.js";
import type { Artifact } from "../runtime.js";

import { compile, SOLC_RANGE, type SolcError, solcVersion } from "./compile.js";
import { interfaceOf, located } from "./interface.js";
import { advance, format, type Site, siteOf } from "./site.js";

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

const isAbi = (value: Definition["using"][string]): value is Abi => Array.isArray(value);

const outputType = (output: Output) =>
  output.kind === "struct" ? `${output.name} memory` : located(output.type, "memory");

const declaredType = (output: Output) =>
  output.kind === "scalar"
    ? `Scalar<${JSON.stringify(output.type)}>`
    : `Struct<${JSON.stringify(output.name)}, { ${Object.entries(output.fields)
        .map(([field, { type }]) => `${JSON.stringify(field)}: Scalar<${JSON.stringify(type)}>`)
        .join("; ")} }>`;

/** The readable Solidity of one root, the constructor's slots, and where each body landed in it. */
function emit(name: string, root: { definition: Definition; renames: readonly Rename[] }, outDir: string) {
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
  // ABIs are the same contract when the interfaces they declare are: key order and unread items don't matter.
  const shapeOf = (abi: Abi) => interfaceOf("$I", abi);
  const merge = (slots: Map<string, Abi>, slot: string, abi: Abi, where: string) => {
    const known = slots.get(slot);
    if (known && known !== abi && shapeOf(known) !== shapeOf(abi))
      throw fail(`slot ${slot} has two different ABIs in ${where}`);
    slots.set(slot, abi);
  };

  // Each definition's slots by its own names, merged from its ABIs and its children's slots.
  const slotsOf = new Map<Definition, Map<string, Abi>>();
  const structs = new Map<string, string>();
  const visiting = new Set<Definition>();
  const visit = (definition: Definition, trail: readonly string[]): Map<string, Abi> => {
    if (visiting.has(definition)) throw fail(`the lenses form a cycle: ${trail.join(" → ")}`);
    const known = slotsOf.get(definition);
    if (known) return known;
    visiting.add(definition);
    const { signature, using, output } = definition;
    const slots = new Map<string, Abi>();
    for (const [alias, value] of Object.entries(using)) if (isAbi(value)) slots.set(alias, value);
    for (const [alias, value] of Object.entries(using)) {
      if (isAbi(value)) continue;
      const child = sourceOf(value);
      if (!child)
        throw fail(
          `.using({ ${alias} }) in ${signature} is neither an ABI nor a source lens. Compose source lenses, not #lenses.`,
        );
      const childSlots = visit(child.definition, [...trail, alias]);
      const names = renamed(
        childSlots.keys(),
        child.renames,
        (from, to) =>
          `${alias}.using({ ${from}: '${to}' }) in ${signature} renames a slot ${child.definition.signature} doesn't have`,
      );
      for (const [slot, abi] of childSlots) merge(slots, names.get(slot)!, abi, signature);
    }
    if (output.kind === "struct") {
      const declaration = `struct ${output.name} { ${Object.entries(output.fields)
        .map(([field, { type }]) => `${type} ${field};`)
        .join(" ")} }`;
      if ((structs.get(output.name) ?? declaration) !== declaration)
        throw fail(`struct ${output.name} has two layouts: ${structs.get(output.name)} and ${declaration}`);
      structs.set(output.name, declaration);
    }
    visiting.delete(definition);
    slotsOf.set(definition, slots);
    return slots;
  };

  const rootSlots = new Map<string, Abi>();
  const own = visit(root.definition, [name]);
  const rootNames = renamed(
    own.keys(),
    root.renames,
    (from) => `.using({ ${from} }) renames a slot ${root.definition.signature} doesn't have`,
  );
  for (const [slot, abi] of own) merge(rootSlots, rootNames.get(slot)!, abi, name);
  const slots = [...rootSlots.keys()].sort();
  const interfaces = new Map<string, { id: string; abi: Abi }>();
  for (const slot of slots) {
    const abi = rootSlots.get(slot)!;
    if (!interfaces.has(shapeOf(abi))) interfaces.set(shapeOf(abi), { id: `$I${interfaces.size}`, abi });
  }
  const iface = (slot: string) => interfaces.get(shapeOf(rootSlots.get(slot)!))!.id;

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
      if (isAbi(value)) return `\n    ${iface(binding.get(alias)!)} ${alias} = slot$${binding.get(alias)};`;
      const child = sourceOf(value)!;
      const names = renamed(slotsOf.get(child.definition)!.keys(), child.renames, () => "checked by visit");
      const childBinding = new Map([...names].map(([slot, name]) => [slot, binding.get(name)!]));
      const helper = helperOf(child.definition, childBinding);
      const { input, output } = child.definition;
      return `\n    function (${located(input.type, "memory")}) internal view returns (${outputType(output)}) ${alias} = ${helper};`;
    });
    const base = `${definition.item.name}$`;
    let helper = base;
    for (let n = 1; [...helpers.values()].includes(helper); n++) helper = `${base}${n}`;
    helpers.set(key, helper);
    functions.push({ helper, definition, aliases });
    return helper;
  };
  const top = helperOf(root.definition, rootNames);
  const { signature, item, input, output } = root.definition;

  let solidity = [
    "// SPDX-License-Identifier: UNLICENSED",
    `// Generated by buildLenses from \`${name}\` for solc ${solcVersion()}. Do not edit.`,
    `pragma solidity ${SOLC_RANGE};`,
    "",
    ...[...interfaces.values()].map(({ id, abi }) => `${interfaceOf(id, abi)}\n`),
    `contract ${CONTRACT} {`,
    ...[...structs.values()].map((declaration) => `  ${declaration}`),
    ...slots.map((slot) => `  ${iface(slot)} private immutable slot$${slot};`),
    "",
    `  constructor(${slots.map((slot) => `${iface(slot)} ${slot}`).join(", ")}) {`,
    ...slots.map((slot) => `    slot$${slot} = ${slot};`),
    "  }",
    "",
    `  function ${item.name}(${located(input.type, "memory")} ${input.name}) external view returns (${outputType(output)}) {`,
    `    return ${top}(${input.name});`,
    "  }",
  ].join("\n");

  const bodies: { start: number; text: string; site: Site | undefined }[] = [];
  for (const { helper, definition, aliases } of functions) {
    const site = siteOf(definition);
    const parameter = definition.input;
    solidity += `\n\n  // ${definition.signature}${site ? ` at ${format(site, outDir)}` : ""}`;
    solidity += `\n  function ${helper}(${located(parameter.type, "memory")} ${parameter.name}) internal view returns (${outputType(definition.output)}) {${aliases.join("")}`;
    bodies.push({ start: Buffer.byteLength(solidity), text: definition.body, site });
    solidity += `${definition.body}\n  }`;
  }
  solidity += "\n}\n";
  return { solidity, slots, bodies, signature, output };
}

/**
 * Builds the lenses `lenses` exports into `outDir`. Pass the module namespace: every export must be
 * a lens, and each is a root. Per root it writes a readable `<name>.sol` and its compiled
 * `<name>.json`, and for all of them an `index.js` and `index.d.ts` to point `#lenses` at. It
 * removes the files the last build wrote for lenses that are gone.
 *
 * With `check`, it writes nothing to `outDir`: it compares what it would write with what is
 * there, and throws listing the files that are stale, missing or left from a removed lens.
 */
export function buildLenses<const lenses extends Readonly<Record<string, LensSource>>>(
  lenses: lenses,
  outDir: string,
  {
    cacheDir = path.resolve("node_modules", ".cache", "viem-dlc-solidity"),
    check = false,
    evmVersion,
  }: BuildOptions = {},
): { [name in keyof lenses]: Artifact } {
  const others = Object.keys(lenses).filter((name) => !sourceOf(lenses[name]));
  if (others.length > 0)
    throw new Error(`the lenses module exports lenses only, and these exports aren't: ${others.join(", ")}`);
  // The roots the last build wrote, read from its index.js, so files of removed lenses can go.
  const index = path.join(outDir, "index.js");
  const previous = fs.existsSync(index)
    ? [...fs.readFileSync(index, "utf8").matchAll(/^export const (\S+) = compiled\(/gm)].map(([, name]) => name!)
    : [];
  if (!check) fs.mkdirSync(outDir, { recursive: true });
  const files = new Map<string, string>();
  const artifacts: Record<string, Artifact> = {};
  const declarations: string[] = [];
  const exports: string[] = [];
  for (const [name, lens] of Object.entries(lenses)) {
    const root = sourceOf(lens)!;
    if (name === "default") throw new Error("default: export each lens by name");
    const { solidity, slots, bodies, signature, output } = emit(name, root, outDir);
    const file = path.join(outDir, `${name}.sol`);
    files.set(`${name}.sol`, solidity);
    // Written before compiling, so a lens solc rejects can be read.
    if (!check) fs.writeFileSync(file, solidity);

    const compiled = compile(CONTRACT, solidity, cacheDir, evmVersion);
    if ("errors" in compiled) {
      const where = (error: SolcError) => {
        const start = error.sourceLocation?.start ?? -1;
        const body = bodies.find((body) => body.start <= start && start < body.start + Buffer.byteLength(body.text));
        if (start < 0) return path.relative(process.cwd(), file);
        const site = body?.site
          ? advance(body.site, body.text, start - body.start)
          : advance({ file, line: 1, column: 1 }, solidity, start);
        return format(site, process.cwd());
      };
      throw new Error(
        `${name}: solc rejected the lens\n${compiled.errors.map((error) => `  ${where(error)}: ${error.type}: ${error.message}`).join("\n")}`,
      );
    }
    artifacts[name] = { ...compiled, slots };
    files.set(`${name}.json`, `${JSON.stringify(artifacts[name], null, 2)}\n`);
    const slot = slots.map((slot) => JSON.stringify(slot)).join(" | ") || "never";
    declarations.push(
      `export declare const ${name}: Lens<${JSON.stringify(signature)}, ${declaredType(output)}, ${slot}>;`,
    );
    exports.push(`export const ${name} = compiled(${JSON.stringify(artifacts[name])});`);
  }
  const built = artifacts as { [name in keyof lenses]: Artifact };

  const header = "// Generated by buildLenses. Do not edit.";
  files.set("index.js", [header, `import { compiled } from "${RUNTIME}";`, "", ...exports, ""].join("\n"));
  files.set(
    "index.d.ts",
    [header, `import type { Lens, Scalar, Struct } from "${RUNTIME}";`, "", ...declarations, ""].join("\n"),
  );

  const extra = previous
    .filter((name) => !(name in artifacts))
    .flatMap((name) => [`${name}.sol`, `${name}.json`])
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
