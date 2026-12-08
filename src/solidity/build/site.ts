import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import type { Definition } from "../lens.js";

export type Site = { file: string; line: number; column: number };

const position = (text: string): { line: number; column: number } => {
  const lines = text.split("\n");
  return { line: lines.length, column: lines.at(-1)!.length + 1 };
};

/**
 * Where a template's body starts in its author file. The stack captured when the template ran
 * names the file and the call; the body's exact start is the occurrence of the template nearest it.
 */
export function siteOf({ stack, body }: Definition): Site | undefined {
  const frame = /(?:\(|at )([^()\s]+):(\d+):(\d+)\)?$/.exec(stack.split("\n")[1]?.trim() ?? "");
  if (!frame) return undefined;
  const file = frame[1]!.startsWith("file:") ? fileURLToPath(frame[1]!) : frame[1]!;
  const site = { file, line: Number(frame[2]), column: Number(frame[3]) };
  let text: string;
  try {
    text = fs.readFileSync(file, "utf8");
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
