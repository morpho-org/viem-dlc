import fs from "node:fs";
import path from "node:path";

import { analyze, ExtractError, SOLIDITY, where } from "./analyze.mjs";
import { createResolver } from "./resolve.mjs";

const SLICEABLE = /\.(m?ts|tsx|m?js)$/;

/**
 * Finds the exported lenses in `files` and slices every local module they reach down to what they need.
 * Returns the roots (export name → file) and, per local file, the sliced source and how its imports resolve.
 */
export function extract(files, { contracts = false, resolve = createResolver() } = {}) {
  const analyses = new Map();
  const analysisOf = (file) => {
    let a = analyses.get(file);
    if (!a) {
      if (!SLICEABLE.test(file)) throw new ExtractError(`${file}: a lens can't reach this file type through a slice`);
      a = analyze(file, fs.readFileSync(file, "utf8"));
      a.kept = new Set(); // units
      a.keptLocals = new Set();
      a.keptExports = new Set();
      a.keptStars = new Set();
      a.edges = new Map(); // spec -> { kind, file }
      analyses.set(file, a);
    }
    return a;
  };
  const edge = (a, spec) => {
    let target = a.edges.get(spec);
    if (!target) a.edges.set(spec, (target = resolve(spec, a.file)));
    return target;
  };
  /** Whether `file` exports `name`, directly or through `export *` of local files. */
  const exportsName = (file, name, seen = new Set()) => {
    if (seen.has(file)) return false;
    seen.add(file);
    const a = analysisOf(file);
    if (a.exports.has(name)) return true;
    return a.stars.some(({ spec }) => { const t = edge(a, spec); return t.kind === "local" && exportsName(t.file, name, seen); });
  };

  const seenNeeds = new Set();
  const need = (file, name) => {
    const key = `${file}\0${name}`;
    if (seenNeeds.has(key)) return;
    seenNeeds.add(key);
    const a = analysisOf(file);
    if (name === "*") {
      for (const exported of a.exports.keys()) need(file, exported);
      for (const star of a.stars) { a.keptStars.add(star); const t = edge(a, star.spec); if (t.kind === "local") need(t.file, "*"); }
      return;
    }
    const exported = a.exports.get(name);
    if (exported?.local !== undefined) { a.keptExports.add(name); return keepLocal(a, exported.local); }
    if (exported) {
      a.keptExports.add(name);
      const t = edge(a, exported.spec);
      if (t.kind === "local") need(t.file, exported.imported);
      return;
    }
    for (const star of a.stars) {
      const t = edge(a, star.spec);
      if (t.kind !== "local" || exportsName(t.file, name)) {
        a.keptStars.add(star);
        if (t.kind === "local") return need(t.file, name);
      }
    }
    if (![...a.keptStars].some((s) => edge(a, s.spec).kind !== "local"))
      throw new ExtractError(`${file} has no export '${name}'`);
  };
  const keepLocal = (a, local, members) => {
    const imported = a.imports.get(local);
    if (imported) {
      a.keptLocals.add(local);
      const t = edge(a, imported.spec);
      if (t.kind !== "local") return;
      if (imported.imported !== "*") return need(t.file, imported.imported);
      for (const member of members === undefined || members === "*" ? ["*"] : members) need(t.file, member);
      return;
    }
    const unit = a.bindings.get(local);
    if (!unit || a.kept.has(unit)) return;
    a.kept.add(unit);
    for (const name of unit.names) a.keptLocals.add(name);
    for (const { node, kind } of unit.hazards)
      throw new ExtractError(`${where(a.file, a.source, node.start)}: ${kind} in '${unit.names.join(", ")}', which a lens needs; the extractor can't evaluate it`);
    if (unit.kind === "enum")
      throw new ExtractError(`${where(a.file, a.source, unit.statement.start)}: enum or namespace '${unit.names[0]}', which a lens needs, isn't erasable TypeScript`);
    for (const ref of unit.refs) if (!unit.names.includes(ref) && (a.imports.has(ref) || a.bindings.has(ref))) keepLocal(a, ref, unit.members.get(ref));
  };

  // Roots: the exported lenses of every file that imports the solidity module.
  const roots = new Map();
  for (const file of files) {
    const a = analysisOf(file);
    if (a.factories.size === 0) continue;
    for (const [exported, target] of a.exports) {
      if (target.local === undefined) continue;
      const kind = a.lensKinds.get(target.local);
      if (kind !== "view" && !(contracts && kind === "contract")) continue;
      const known = roots.get(exported);
      if (known) throw new ExtractError(`two lenses export the name '${exported}': ${known} and ${file}`);
      roots.set(exported, file);
      need(file, exported);
    }
  }

  // A view() outside every kept statement is a lens the build can't see: in a function, or unreachable from a root.
  for (const a of analyses.values()) {
    const keptStatements = new Set([...a.kept].map((unit) => unit.statement));
    for (const { node, statement } of a.viewCalls)
      if (!keptStatements.has(statement))
        throw new ExtractError(`${where(a.file, a.source, node.start)}: this view() isn't an exported top-level lens or reachable from one, so the build can't see it`);
  }

  // Statements the slice drops must not touch what it keeps: they could mutate it.
  for (const a of analyses.values())
    for (const other of a.others)
      for (const ref of other.refs)
        if (a.keptLocals.has(ref) && !a.imports.has(ref))
          throw new ExtractError(`${where(a.file, a.source, other.statement.start)}: this top-level statement uses '${ref}', which a lens needs, and the extractor drops it`);

  const slices = new Map();
  for (const a of analyses.values())
    if (a.kept.size + a.keptExports.size + a.keptStars.size > 0) slices.set(a.file, { source: emit(a), edges: a.edges, dropped: a.bareImports.map((s) => s.source.value) });
  return { roots, slices };
}

/** The file with everything outside the slice blanked, so every kept line and column stays where it was. */
function emit(a) {
  const out = a.source.replace(/[^\n]/g, " ").split("");
  const put = (start, end, text) => {
    // Kept text never moves; a rewritten import longer than the original (rare) spills onto its last column.
    for (let i = 0; i < Math.min(text.length, end - start); i++) out[start + i] = text[i];
    if (text.length > end - start) out[end - 1] += text.slice(end - start);
  };
  const copy = ({ start, end }) => put(start, end, a.source.slice(start, end));
  const statements = new Set();
  for (const unit of a.kept) statements.add(unit.statement);
  for (const s of statements) copy(s);
  for (const { statement, specifiers } of a.importStatements) {
    const kept = specifiers.filter((s) => a.keptLocals.has(s.local));
    if (kept.length === 0) continue;
    const parts = [];
    const named = [];
    for (const s of kept)
      if (s.imported === "default") parts.unshift(s.local);
      else if (s.imported === "*") parts.push(`* as ${s.local}`);
      else named.push(s.imported === s.local ? s.local : `${/^[\p{ID_Start}$_][\p{ID_Continue}$]*$/u.test(s.imported) ? s.imported : JSON.stringify(s.imported)} as ${s.local}`);
    if (named.length) parts.push(`{ ${named.join(", ")} }`);
    const attributes = statement.attributes?.length ? ` with { ${statement.attributes.map((x) => a.source.slice(x.start, x.end)).join(", ")} }` : "";
    put(statement.start, statement.end, `import ${parts.join(", ")} from ${JSON.stringify(statement.source.value)}${attributes}`);
  }
  // `export { … }` lists, local and re-exporting, keep only the names something needs.
  const lists = new Map();
  for (const [exported, target] of a.exports)
    if (target.statement && a.keptExports.has(exported) && !statements.has(target.statement))
      lists.set(target.statement, [...(lists.get(target.statement) ?? []), [exported, target]]);
  for (const [statement, entries] of lists) {
    const names = entries.map(([exported, t]) => {
      const local = t.local ?? t.imported;
      return local === exported ? JSON.stringify(local).slice(1, -1) : `${local === "*default*" ? "default" : local} as ${exported}`;
    });
    const from = statement.source ? ` from ${JSON.stringify(statement.source.value)}` : "";
    put(statement.start, statement.end, statement.type === "ExportAllDeclaration" ? `export * as ${entries[0][0]}${from};` : `export { ${names.join(", ")} }${from};`);
  }
  for (const star of a.keptStars) copy(star.statement);
  return out.join("");
}
