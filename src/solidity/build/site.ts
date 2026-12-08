import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import type { ContractSource, Definition } from "../lens.js";

export type Site = { file: string; line: number; column: number };

const position = (text: string): { line: number; column: number } => {
  const lines = text.split("\n");
  return { line: lines.length, column: lines.at(-1)!.length + 1 };
};

/** The call a captured stack names: the frame right after the function that captured it. */
function caller(stack: string): Site | undefined {
  const frame = /(?:\(|at )([^()\s]+):(\d+):(\d+)\)?$/.exec(stack.split("\n")[1]?.trim() ?? "");
  if (!frame) return undefined;
  const file = frame[1]!.startsWith("file:") ? fileURLToPath(frame[1]!) : frame[1]!;
  return { file, line: Number(frame[2]), column: Number(frame[3]) };
}

/** The file and name a `contract()` points at, a relative path resolved against the module that called it. */
export function resolveContract({ path: given, name, stack }: ContractSource): { file: string; name: string } {
  const from = path.dirname(caller(stack)?.file ?? path.join(process.cwd(), "-"));
  const file = given.startsWith("file:") ? fileURLToPath(given) : path.resolve(from, given);
  return { file, name: name ?? path.basename(file, ".sol") };
}

/**
 * Where a template's body starts in its author file. The stack captured when the template ran
 * names the file and the call; the body's exact start is the occurrence of the template nearest it.
 */
export function siteOf({ stack, body }: Definition): Site | undefined {
  const site = caller(stack);
  if (!site) return undefined;
  let text: string;
  try {
    text = fs.readFileSync(site.file, "utf8");
  } catch {
    return site;
  }
  const reported =
    text
      .split("\n")
      .slice(0, site.line - 1)
      .join("\n").length + site.column;
  let nearest = -1;
  for (let at = text.indexOf(`\`${body}\``); at >= 0; at = text.indexOf(`\`${body}\``, at + 1))
    if (nearest < 0 || Math.abs(at - reported) < Math.abs(nearest - reported)) nearest = at;
  return nearest < 0 ? site : { file: site.file, ...position(text.slice(0, nearest + 1)) };
}

/** The position `bytes` UTF-8 bytes into `text`, which starts at `start`. */
export function advance(start: Site, text: string, bytes: number): Site {
  const prefix = Buffer.from(text).subarray(0, bytes).toString();
  const { line, column } = position(prefix);
  return { file: start.file, line: start.line + line - 1, column: line === 1 ? start.column + column - 1 : column };
}

/** A site as file:line:column, with the file relative to the directory `from`. */
export const format = ({ file, line, column }: Site, from: string) => `${path.relative(from, file)}:${line}:${column}`;
