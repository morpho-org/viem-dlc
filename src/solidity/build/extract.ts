/**
 * Finds the lenses written inline in a module and slices the module down to what they need, so the build
 * can evaluate them without running the rest of the module. Only the scanned module is sliced: whatever it
 * imports is loaded by Node as written, and runs whole.
 */
import { createRequire } from "node:module";
import path from "node:path";
import vm from "node:vm";

import {
  ARRAY_MUTATORS,
  type EstreeNode,
  factoryOf,
  lensBindings,
  lensFactories,
  memberRoot,
  nameOf,
  OBJECT_MUTATORS,
  SOLIDITY,
  TYPE_WRAPPERS,
  unwrap,
} from "../../internal/lens-roots.js";

export { SOLIDITY };

const TYPE_KEYS = new Set([
  "typeAnnotation",
  "typeParameters",
  "typeArguments",
  "returnType",
  "superTypeArguments",
  "implements",
  "decorators",
]);
const MUTATING_METHODS = new Set([...ARRAY_MUTATORS, "set", "add", "delete", "clear"]);
const MUTATING_STATICS = new Set([
  ...[...OBJECT_MUTATORS, "freeze"].map((name) => `Object.${name}`),
  ...["set", "defineProperty", "deleteProperty", "setPrototypeOf"].map((name) => `Reflect.${name}`),
]);
const IDENTIFIER = /^[\p{ID_Start}$_][\p{ID_Continue}$]*$/u;

/** What a lens may read without importing it: the language's own globals, and the console. */
const BUILTINS = new Set([
  ...(vm.runInNewContext("Object.getOwnPropertyNames(globalThis)") as string[]).filter((name) => name !== "globalThis"),
  "console",
]);

/** An ESTree node, as oxc-parser gives it, with its offsets. */
type Node = EstreeNode & { start: number; end: number };

export class ExtractError extends Error {}

type Parser = {
  parseSync(file: string, source: string, options: object): { program: Node; errors: { message: string }[] };
};
let parser: Parser | undefined;
const require = createRequire(import.meta.url);

/** oxc-parser, an optional peer dependency the build loads only when it extracts lenses. */
function parse(file: string, source: string): Node {
  try {
    parser ??= require("oxc-parser") as Parser;
  } catch (cause) {
    throw new Error(
      "oxc-parser is not installed. It is an optional peer dependency of @morpho-org/viem-dlc, needed only to build lenses: add oxc-parser as a devDependency.",
      { cause },
    );
  }
  const { program, errors } = parser.parseSync(file, source, { sourceType: "module", lang: langOf(file) });
  if (errors.length > 0) throw new ExtractError(`${path.relative(process.cwd(), file)}: ${errors[0]!.message}`);
  return program;
}

const langOf = (file: string) =>
  /\.[mc]?tsx$/.test(file) ? "tsx" : /\.[mc]?ts$/.test(file) ? "ts" : /\.jsx$/.test(file) ? "jsx" : "js";

const isNode = (value: unknown): value is Node =>
  typeof value === "object" && value !== null && typeof (value as Node).type === "string";

const childNodes = (node: Node, skipTypes = true): [string, Node][] =>
  Object.entries(node).flatMap(([key, value]) =>
    skipTypes && TYPE_KEYS.has(key)
      ? []
      : Array.isArray(value)
        ? value.filter(isNode).map((item): [string, Node] => [key, item])
        : isNode(value)
          ? [[key, value]]
          : [],
  );

const bindingNames = (pattern: Node | null | undefined, names: string[] = []): string[] => {
  if (!pattern) return names;
  switch (pattern.type) {
    case "Identifier":
      names.push(pattern.name as string);
      break;
    case "ObjectPattern":
      for (const property of pattern.properties as Node[])
        bindingNames(property.type === "RestElement" ? (property.argument as Node) : (property.value as Node), names);
      break;
    case "ArrayPattern":
      for (const element of pattern.elements as (Node | null)[]) bindingNames(element, names);
      break;
    case "RestElement":
      bindingNames(pattern.argument as Node, names);
      break;
    case "AssignmentPattern":
      bindingNames(pattern.left as Node, names);
      break;
    case "TSParameterProperty":
      bindingNames(pattern.parameter as Node, names);
      break;
  }
  return names;
};

type Hazard = { node: Node; kind: string };

/**
 * What a top-level statement reads: every identifier outside type positions, property keys and member
 * names that nothing inside the statement declares, the calls it makes to such names (`f()`, `ns.f()`),
 * and the constructs a slice can't evaluate. Scopes are functions; a block's declarations count for its
 * whole function.
 */
function scan(root: Node) {
  const refs = new Set<string>();
  const hazards: Hazard[] = [];
  const calls: { node: Node; callee: Node }[] = [];
  const scopes: Set<string>[] = [];
  const declared = (name: string) => scopes.some((scope) => scope.has(name));
  /** The names a function or block declares, without entering nested functions. */
  const declarations = (node: Node, names = new Set<string>()): Set<string> => {
    for (const [, child] of childNodes(node)) {
      if (child.type === "VariableDeclarator") for (const name of bindingNames(child.id as Node)) names.add(name);
      if ((child.type === "FunctionDeclaration" || child.type === "ClassDeclaration") && child.id)
        names.add((child.id as Node).name as string);
      if (child.type === "CatchClause") for (const name of bindingNames(child.param as Node)) names.add(name);
      if (!/Function/.test(child.type)) declarations(child, names);
    }
    return names;
  };
  const walk = (node: Node): void => {
    if (TYPE_WRAPPERS.has(node.type)) {
      walk(node.expression as Node);
      return;
    }
    if (node.type.startsWith("TS")) {
      if (node.type === "TSEnumDeclaration" || node.type === "TSModuleDeclaration")
        hazards.push({ node, kind: "an enum or namespace, which Node can't strip" });
      if (node.type === "TSImportEqualsDeclaration") hazards.push({ node, kind: "import = require()" });
      return;
    }
    switch (node.type) {
      case "Identifier": {
        const name = node.name as string;
        if (!declared(name)) refs.add(name);
        return;
      }
      case "JSXElement":
      case "JSXFragment":
        hazards.push({ node, kind: "JSX" });
        return;
      case "ImportExpression":
        hazards.push({ node, kind: "a dynamic import()" });
        break;
      case "MetaProperty":
        return;
      case "CallExpression": {
        const callee = unwrap(node.callee as Node);
        const object = callee.type === "MemberExpression" ? unwrap(callee.object as Node) : callee;
        if (object.type === "Identifier" && !declared(object.name as string)) {
          calls.push({ node, callee });
          if (callee.name === "require") hazards.push({ node, kind: "require()" });
        }
        break;
      }
    }
    const isFunction = /Function/.test(node.type);
    if (isFunction) {
      const names = declarations(node.body as Node);
      for (const param of node.params as Node[]) for (const name of bindingNames(param)) names.add(name);
      if (node.type === "FunctionExpression" && node.id) names.add((node.id as Node).name as string);
      scopes.push(names);
    }
    for (const [childKey, child] of childNodes(node)) {
      if (childKey === "property" && node.type === "MemberExpression" && !node.computed) continue;
      if (
        childKey === "key" &&
        !node.computed &&
        /^(Property|MethodDefinition|PropertyDefinition|AccessorProperty)$/.test(node.type)
      )
        continue;
      if (childKey === "label") continue;
      if ((node.type === "FunctionDeclaration" || node.type === "FunctionExpression") && childKey === "id") continue;
      if (node.type === "ClassDeclaration" && childKey === "id") continue;
      if (node.type === "VariableDeclarator" && childKey === "id") {
        for (const name of bindingNames(child)) if (!declared(name)) scopes.at(-1)?.add(name);
        walkPattern(child);
        continue;
      }
      if (isFunction && childKey === "params") {
        walkPattern(child);
        continue;
      }
      walk(child);
    }
    if (isFunction) scopes.pop();
  };
  /** What a binding pattern runs: its defaults and computed keys, not the names it declares. */
  const walkPattern = (pattern: Node | null | undefined): void => {
    if (!pattern) return;
    switch (pattern.type) {
      case "AssignmentPattern":
        walkPattern(pattern.left as Node);
        walk(pattern.right as Node);
        break;
      case "ArrayPattern":
        for (const element of pattern.elements as (Node | null)[]) walkPattern(element);
        break;
      case "ObjectPattern":
        for (const property of pattern.properties as Node[])
          if (property.type === "RestElement") walkPattern(property.argument as Node);
          else {
            if (property.computed) walk(property.key as Node);
            walkPattern(property.value as Node);
          }
        break;
      case "RestElement":
        walkPattern(pattern.argument as Node);
        break;
      case "TSParameterProperty":
        walkPattern(pattern.parameter as Node);
        break;
      case "Identifier":
        break;
      default:
        walk(pattern);
    }
  };
  walk(root);
  return { refs, hazards, calls };
}

/**
 * Where `root` mutates one of `targets`: an assignment through it, `delete`, a mutating method or static.
 * Functions `root` only defines are entered with `intoFunctions`, for a function a statement calls.
 */
function mutationOf(
  root: Node,
  targets: ReadonlySet<string>,
  intoFunctions: boolean,
): { node: Node; name: string } | undefined {
  let found: { node: Node; name: string } | undefined;
  const hit = (node: Node, target: Node) => {
    const name = memberRoot(target)?.name as string | undefined;
    if (!found && name !== undefined && targets.has(name)) found = { node, name };
  };
  const walk = (node: Node) => {
    if (found || node.type.startsWith("TS")) return;
    if (!intoFunctions && node !== root && /Function/.test(node.type)) return;
    switch (node.type) {
      case "AssignmentExpression":
        hit(node, node.left as Node);
        break;
      case "UpdateExpression":
        hit(node, node.argument as Node);
        break;
      case "UnaryExpression":
        if (node.operator === "delete") hit(node, node.argument as Node);
        break;
      case "CallExpression": {
        const callee = unwrap(node.callee as Node);
        if (callee.type === "MemberExpression" && !callee.computed) {
          const method = ((callee.property as Node).name as string) ?? "";
          const object = unwrap(callee.object as Node);
          if (MUTATING_METHODS.has(method)) hit(node, object);
          if (object.type === "Identifier" && MUTATING_STATICS.has(`${object.name as string}.${method}`)) {
            const [first] = node.arguments as Node[];
            if (first) hit(node, first);
          }
        }
        break;
      }
    }
    for (const [, child] of childNodes(node)) walk(child);
  };
  walk(root);
  return found;
}

/**
 * A top-level statement, or one declarator of a variable statement, and what it reads. `statement` is a
 * statement that declares nothing, which the slice always drops.
 */
type Unit = {
  statement: Node;
  declaration: Node;
  names: string[];
  kind: "variable" | "function" | "class" | "enum" | "default" | "statement";
} & ReturnType<typeof scan>;

type ImportStatement = { statement: Node; specifiers: { local: string; imported: string }[] };

/** A module's top level: its imports, its units and the bindings they declare, and its own exports. */
type TopLevel = {
  imports: ReadonlySet<string>;
  importStatements: ImportStatement[];
  units: Unit[];
  bindings: ReadonlyMap<string, Unit>;
  exports: ReadonlyMap<string, { local: string; statement: Node }>;
};

/** An exported lens or contract: `renamed` is a `.rename()` of an import, which may turn out not to be a lens. */
export type Root = { name: string; kind: "view" | "renamed" | "contract"; file: string; line: number };

/** What `extract` makes of one module: its roots, and the slice that defines them. */
export type Extraction = { file: string; roots: Root[]; slice: string };

function readTopLevel(program: Node): TopLevel {
  const imports = new Set<string>();
  const importStatements: ImportStatement[] = [];
  const units: Unit[] = [];
  const bindings = new Map<string, Unit>();
  const exports = new Map<string, { local: string; statement: Node }>();
  const addUnit = (statement: Node, declaration: Node, names: string[], kind: Unit["kind"]) => {
    const unit: Unit = { statement, declaration, names, kind, ...scan(declaration) };
    units.push(unit);
    for (const name of names) bindings.set(name, unit);
    return names;
  };
  /** The names `declaration` declares as units, or `undefined` when it declares nothing that runs. */
  const declare = (statement: Node, declaration: Node): string[] | undefined => {
    if (declaration.declare) return undefined;
    const id = declaration.id as Node | null | undefined;
    switch (declaration.type) {
      case "VariableDeclaration":
        return (declaration.declarations as Node[]).flatMap((declarator) =>
          addUnit(statement, declarator, bindingNames(declarator.id as Node), "variable"),
        );
      case "FunctionDeclaration":
      case "ClassDeclaration":
        if (!id) return undefined;
        return addUnit(
          statement,
          declaration,
          [id.name as string],
          declaration.type === "ClassDeclaration" ? "class" : "function",
        );
      case "TSEnumDeclaration":
      case "TSModuleDeclaration":
        return addUnit(statement, declaration, id?.type === "Identifier" ? [id.name as string] : [], "enum");
      default:
        return undefined;
    }
  };
  for (const statement of program.body as Node[]) {
    switch (statement.type) {
      case "ImportDeclaration": {
        if (statement.importKind === "type") break;
        const specifiers = (statement.specifiers as Node[])
          .filter((specifier) => specifier.importKind !== "type")
          .map((specifier) => ({
            local: (specifier.local as Node).name as string,
            imported:
              specifier.type === "ImportDefaultSpecifier"
                ? "default"
                : specifier.type === "ImportNamespaceSpecifier"
                  ? "*"
                  : nameOf(specifier.imported as Node),
          }));
        for (const { local } of specifiers) imports.add(local);
        importStatements.push({ statement, specifiers });
        break;
      }
      case "ExportNamedDeclaration":
        if (statement.exportKind === "type") break;
        if (statement.declaration)
          for (const name of declare(statement, statement.declaration as Node) ?? [])
            exports.set(name, { local: name, statement });
        else if (!statement.source)
          for (const specifier of statement.specifiers as Node[])
            if (specifier.exportKind !== "type")
              exports.set(nameOf(specifier.exported as Node), { local: nameOf(specifier.local as Node), statement });
        break;
      case "ExportDefaultDeclaration": {
        const declaration = statement.declaration as Node;
        if (/^(FunctionDeclaration|ClassDeclaration)$/.test(declaration.type) && declaration.id)
          declare(statement, declaration);
        else if (!declaration.type.startsWith("TSInterface")) addUnit(statement, declaration, [], "default");
        break;
      }
      case "ExportAllDeclaration":
      case "TSExportAssignment":
      case "TSNamespaceExportDeclaration":
        break;
      default:
        if (!declare(statement, statement) && !/^TS(TypeAlias|Interface)Declaration$/.test(statement.type))
          if (!statement.declare) addUnit(statement, statement, [], "statement");
    }
  }
  return { imports, importStatements, units, bindings, exports };
}

/**
 * Slices `source`, the module at `file`, down to its exported lenses and contracts and what they read.
 * A lens is an exported top-level `const` whose initializer is a `view(…)` chain, or a `.rename()` of one;
 * every other `view()` is refused, as is what a slice can't reproduce. Returns `undefined` for a module
 * that doesn't import the lens factories.
 */
export function extract(file: string, source: string): Extraction | undefined {
  const program = parse(file, source);
  const factories = lensFactories(program.body as Node[]);
  if (factories.size === 0) return undefined;
  const lenses = lensBindings(program.body as Node[], factories);
  const topLevel = readTopLevel(program);
  const { units, bindings, exports } = topLevel;
  const relative = path.relative(process.cwd(), file);
  const at = (node: Node) => {
    const before = source.slice(0, node.start).split("\n");
    return `${relative}:${before.length}:${before.at(-1)!.length + 1}`;
  };

  // Every view() must be the call a top-level lens binding's chain starts at.
  const lensCalls = new Set([...lenses.values()].flatMap(({ call }) => (call ? [call] : [])));
  for (const { calls } of units)
    for (const { node, callee } of calls)
      if (factoryOf(callee, factories) === "view" && !lensCalls.has(node))
        throw new ExtractError(
          `${at(node)}: a lens is an exported top-level const whose value is a view(…) chain, and this view() isn't one: the build can't see it`,
        );

  const roots: Root[] = [...exports].flatMap(([name, { local }]) => {
    const lens = lenses.get(local);
    if (!lens) return [];
    const line = source.slice(0, bindings.get(local)!.statement.start).split("\n").length;
    return [{ name, kind: lens.kind, file, line }];
  });
  const kept = keepWhatRootsRead(topLevel, roots, at);
  refuseHiddenLenses(topLevel, lenses, kept, at);
  refuseDroppedChanges(topLevel, kept, at);
  refuseDroppedGlobals(topLevel, kept, at);
  return { file, roots, slice: emit(source, topLevel, kept, roots) };
}

type Locate = (node: Node) => string;
type Kept = { units: ReadonlySet<Unit>; locals: ReadonlySet<string> };

/** The units and the imports the roots read, transitively, refusing what a slice can't evaluate. */
function keepWhatRootsRead({ imports, bindings, exports }: TopLevel, roots: readonly Root[], at: Locate): Kept {
  const units = new Set<Unit>();
  const locals = new Set<string>();
  const keep = (local: string) => {
    if (imports.has(local)) {
      locals.add(local);
      return;
    }
    const unit = bindings.get(local);
    if (!unit || units.has(unit)) return;
    units.add(unit);
    for (const name of unit.names) locals.add(name);
    for (const { node, kind } of unit.hazards)
      throw new ExtractError(
        `${at(node)}: ${kind} in ${unit.names.join(", ")}, which a lens reads; the build can't evaluate it`,
      );
    if (unit.kind === "enum")
      throw new ExtractError(
        `${at(unit.statement)}: ${unit.names[0]}, which a lens reads, is an enum or namespace, which Node can't strip`,
      );
    for (const ref of unit.refs) if (!unit.names.includes(ref)) keep(ref);
  };
  for (const root of roots) keep(exports.get(root.name)!.local);
  return { units, locals };
}

/** Refuses a lens the build can't see: one nothing exported uses, or one called but not exported. */
function refuseHiddenLenses(
  { units, bindings, exports }: TopLevel,
  lenses: ReturnType<typeof lensBindings>,
  kept: Kept,
  at: Locate,
) {
  const exported = new Set([...exports.values()].map(({ local }) => local));
  for (const [name, lens] of lenses) {
    if (lens.kind === "contract" || exported.has(name)) continue;
    const unit = bindings.get(name)!;
    if (!kept.units.has(unit))
      throw new ExtractError(
        `${at(unit.statement)}: lens ${name} is neither exported nor used by an exported lens, so the build can't see it: export it`,
      );
    for (const other of units)
      for (const { node, callee } of other === unit ? [] : other.calls)
        if (callee.type === "Identifier" && callee.name === name)
          throw new ExtractError(
            `${at(node)}: lens ${name} is called here but not exported, and the build builds only exported lenses: export it`,
          );
  }
}

/** Refuses a statement the slice drops that uses or changes what it keeps, itself or through a function it reaches. */
function refuseDroppedChanges({ imports, units, bindings }: TopLevel, kept: Kept, at: Locate) {
  /** The units `refs` reach, through what each of them reads. */
  const reached = (refs: Iterable<string>) => {
    const seen = new Set<Unit>();
    const queue = [...refs];
    for (let ref = queue.shift(); ref !== undefined; ref = queue.shift()) {
      const unit = bindings.get(ref);
      if (!unit || seen.has(unit)) continue;
      seen.add(unit);
      queue.push(...unit.refs);
    }
    return seen;
  };
  for (const unit of units) {
    if (kept.units.has(unit) || unit.kind === "function" || unit.kind === "enum") continue;
    const { statement, declaration, refs } = unit;
    const used =
      unit.kind === "statement" ? [...refs].find((ref) => kept.locals.has(ref) && !imports.has(ref)) : undefined;
    if (used !== undefined)
      throw new ExtractError(
        `${at(statement)}: this top-level statement uses ${used}, which a lens reads, and the build drops it: move it into a function, or the lens to a module of its own`,
      );
    for (const target of [declaration, ...[...reached(refs)].map((reachedUnit) => reachedUnit.declaration)]) {
      const mutation = mutationOf(target, kept.locals, target !== declaration);
      if (mutation)
        throw new ExtractError(
          `${at(statement)}: this top-level statement changes ${mutation.name}${target === declaration ? "" : ` (at ${at(mutation.node)})`}, which a lens reads, and the build drops it: change ${mutation.name} where it is declared, or move the lens to a module of its own`,
        );
    }
  }
}

/** Refuses a global a kept unit reads when the slice drops an import that may set it. */
function refuseDroppedGlobals({ imports, importStatements, bindings }: TopLevel, kept: Kept, at: Locate) {
  const dropped = importStatements.filter(({ specifiers }) => !specifiers.some(({ local }) => kept.locals.has(local)));
  if (dropped.length === 0) return;
  const named = dropped.map(({ statement }) => `import "${(statement.source as Node).value as string}"`).join(", ");
  for (const unit of kept.units)
    for (const name of unit.refs)
      if (!bindings.has(name) && !imports.has(name) && !BUILTINS.has(name))
        throw new ExtractError(
          `${at(unit.statement)}: ${unit.names.join(", ")} reads the global ${name}, and the build drops ${named}, which may set it: import what the lens reads instead`,
        );
}

/** The module with everything outside the slice blanked, so every kept line and column stays where it was. */
function emit(source: string, { importStatements, exports }: TopLevel, kept: Kept, roots: readonly Root[]): string {
  const out = source.replace(/[^\n]/g, " ").split("");
  const copy = (start: number, end: number) => {
    for (let i = start; i < end; i++) out[i] = source[i]!;
  };
  /** Writes one line of `text` over `start`–`end`, starting on the range's first line, which it may run past. */
  const rewrite = (start: number, end: number, text: string) => {
    const newline = source.indexOf("\n", start);
    const lineEnd = newline < 0 || newline > end ? end : newline;
    for (let i = 0; i < Math.min(text.length, lineEnd - start); i++) out[start + i] = text[i]!;
    if (text.length > lineEnd - start) out[lineEnd - 1] += text.slice(lineEnd - start);
  };
  const statements = new Set([...kept.units].map((unit) => unit.statement));
  const keptDeclarations = new Set([...kept.units].map((unit) => unit.declaration));
  for (const statement of statements) {
    const declaration = (statement.type === "ExportNamedDeclaration" ? statement.declaration : statement) as Node;
    if (declaration.type !== "VariableDeclaration") {
      copy(statement.start, statement.end);
      continue;
    }
    // Only the declarators a lens reads, with the commas between kept ones.
    const declarators = declaration.declarations as Node[];
    const last = declarators.reduce((found, declarator, i) => (keptDeclarations.has(declarator) ? i : found), -1);
    copy(statement.start, declarators[0]!.start);
    declarators.forEach((declarator, i) => {
      if (keptDeclarations.has(declarator))
        copy(declarator.start, i < last ? declarators[i + 1]!.start : declarator.end);
    });
    copy(declarators.at(-1)!.end, statement.end);
  }
  for (const { statement, specifiers } of importStatements) {
    const used = specifiers.filter(({ local }) => kept.locals.has(local));
    if (used.length === 0) continue;
    const attributes = statement.attributes as Node[] | undefined;
    const from = ` from ${JSON.stringify((statement.source as Node).value)}${
      attributes?.length ? ` with { ${attributes.map(({ start, end }) => source.slice(start, end)).join(", ")} }` : ""
    };`;
    const clauses = used.map(({ local, imported }) =>
      imported === "default"
        ? `import ${local}${from}`
        : imported === "*"
          ? `import * as ${local}${from}`
          : `import { ${imported === local ? local : `${IDENTIFIER.test(imported) ? imported : JSON.stringify(imported)} as ${local}`} }${from}`,
    );
    rewrite(statement.start, statement.end, clauses.join(" "));
  }
  // `export { … }` lists keep only the roots they name.
  const lists = new Map<Node, string[]>();
  for (const { name } of roots) {
    const { local, statement } = exports.get(name)!;
    if (statements.has(statement)) continue;
    lists.set(statement, [...(lists.get(statement) ?? []), local === name ? name : `${local} as ${name}`]);
  }
  for (const [statement, names] of lists) rewrite(statement.start, statement.end, `export { ${names.join(", ")} };`);
  return out.join("");
}
