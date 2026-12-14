import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { type ContractSource, type Definition, isPackagePath } from "../lens.js";

import { resolveImport } from "./compile.js";

export type Site = { file: string; line: number; column: number };

const position = (text: string): { line: number; column: number } => {
  const lines = text.split("\n");
  return { line: lines.length, column: lines.at(-1)!.length + 1 };
};

/** The call a captured stack names: the frame right after the function that captured it. */
export function caller(stack: string): Site | undefined {
  const frame = /(?:\(|at )([^()\s]+):(\d+):(\d+)\)?$/.exec(stack.split("\n")[1]?.trim() ?? "");
  if (!frame) return undefined;
  const file = frame[1]!.startsWith("file:") ? fileURLToPath(frame[1]!) : frame[1]!;
  return { file, line: Number(frame[2]), column: Number(frame[3]) };
}

/** The name in the nearest `package.json` at or above `file`. */
export function packageNameOf(file: string): string | undefined {
  for (let dir = path.dirname(file); ; dir = path.dirname(dir)) {
    try {
      return (JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8")) as { name?: string }).name;
    } catch {}
    if (dir === path.dirname(dir)) return undefined;
  }
}

/**
 * The file a `contract()` path names from `importer`, the module that called it: a relative or absolute
 * path or a `file:` URL as written, and a package specifier or `#` import as Node resolves it there,
 * `exports` and self-reference included. A package specifier Node can't resolve, such as a file `exports`
 * doesn't map, is looked for in the `node_modules` folders above the module, as a Solidity import is.
 */
function contractFile(given: string, importer: string): string {
  if (given.startsWith("file:")) return fileURLToPath(given);
  const isImport = given.startsWith("#");
  if (!isImport && !isPackagePath(given)) return path.resolve(path.dirname(importer), given);
  try {
    return createRequire(importer).resolve(given);
  } catch {
    const found = isImport ? undefined : resolveImport(importer, given);
    return found ?? path.join(path.dirname(importer), "node_modules", given);
  }
}

/** The file and name a `contract()` points at, resolved from the module that called it. */
export function resolveContract({ path: given, name, stack }: ContractSource): { file: string; name: string } {
  const file = contractFile(given, caller(stack)?.file ?? path.join(process.cwd(), "-"));
  return { file, name: name ?? path.basename(file, ".sol") };
}

/**
 * Where each of a template's raw strings starts in its author file. The stack captured when the
 * template ran names the file and the call; the template starts at the occurrence of its first string
 * nearest that call, and each later string is the next occurrence after the one before.
 */
export function sitesOf({ stack, strings }: Definition): (Site | undefined)[] {
  const site = caller(stack);
  let text: string | undefined;
  try {
    text = site && fs.readFileSync(site.file, "utf8");
  } catch {}
  if (!site || text === undefined) return strings.map(() => site);
  const source = text;
  const delimiterAfter = (i: number) => (i === strings.length - 1 ? "`" : "${");
  const callOffset =
    source
      .split("\n")
      .slice(0, site.line - 1)
      .join("\n").length + site.column;
  const firstString = `\`${strings[0]}${delimiterAfter(0)}`;
  let offset = -1;
  for (
    let candidate = source.indexOf(firstString);
    candidate >= 0;
    candidate = source.indexOf(firstString, candidate + 1)
  )
    if (offset < 0 || Math.abs(candidate - callOffset) < Math.abs(offset - callOffset)) offset = candidate;
  if (offset < 0) return strings.map(() => site);
  offset += 1;
  return strings.map((string, i) => {
    if (offset < 0) return undefined;
    if (i > 0) offset = source.indexOf(string + delimiterAfter(i), offset);
    if (offset < 0) return undefined;
    const found = { file: site.file, ...position(source.slice(0, offset)) };
    offset += string.length;
    return found;
  });
}

/** The position `bytes` UTF-8 bytes into `text`, which starts at `start`. */
export function advance(start: Site, text: string, bytes: number): Site {
  const prefix = Buffer.from(text).subarray(0, bytes).toString();
  const { line, column } = position(prefix);
  return { file: start.file, line: start.line + line - 1, column: line === 1 ? start.column + column - 1 : column };
}

/** A site as file:line:column, with the file relative to the directory `from`. */
export const format = ({ file, line, column }: Site, from: string) => `${path.relative(from, file)}:${line}:${column}`;
