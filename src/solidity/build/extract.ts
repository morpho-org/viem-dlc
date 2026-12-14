/**
 * Finds the lenses written inline in a module and slices the module down to what they need, so the build
 * can evaluate them without running the rest of the module. Only the scanned module is sliced: whatever it
 * imports is loaded by Node as written, and runs whole.
 */
import { createRequire } from "node:module";
import path from "node:path";
import vm from "node:vm";

import {
  type EstreeNode,
  factoryOf,
  lensBindings,
  lensFactories,
  nameOf,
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
const MUTATING_METHODS = new Set([
  "push",
  "pop",
  "shift",
  "unshift",
  "splice",
  "sort",
  "reverse",
  "fill",
  "copyWithin",
  "set",
  "add",
  "delete",
  "clear",
]);
const MUTATING_STATICS = new Set([
  "Object.assign",
  "Object.defineProperty",
  "Object.defineProperties",
  "Object.setPrototypeOf",
  "Object.freeze",
  "Reflect.set",
  "Reflect.defineProperty",
  "Reflect.deleteProperty",
  "Reflect.setPrototypeOf",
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

/** The identifier a member chain starts at: `abi` in `abi.items[0].name`. */
function rootIdentifier(node: Node): string | undefined {
  const inner = unwrap(node);
  if (inner.type === "Identifier") return inner.name as string;
  if (inner.type === "MemberExpression") return rootIdentifier(inner.object as Node);
  return undefined;
}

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
  return { refs, free: refs, hazards, calls };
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
    const name = rootIdentifier(target);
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

type Unit = {
  statement: Node;
  declaration: Node;
  names: string[];
  kind: "variable" | "function" | "class" | "enum" | "default";
} & ReturnType<typeof scan>;

type Import = { spec: string; imported: string; statement: Node };

/** An exported lens or contract: `renamed` is a `.rename()` of an import, which may turn out not to be a lens. */
export type Root = { name: string; kind: "view" | "renamed" | "contract"; file: string; line: number };

/** What `extract` makes of one module: its roots, and the slice that defines them. */
export type Extraction = { file: string; roots: Root[]; slice: string };

/**
 * Slices `source`, the module at `file`, down to its exported lenses and contracts and what they read.
 * A lens is an exported top-level `const` whose initializer is a `view(…)` chain, or a `.rename()` of one;
 * every other `view()` is refused, as is what a slice can't reproduce. Returns `undefined` for a module
 * that doesn't import the lens factories.
 */
export function extract(file: string, source: string): Extraction | undefined {
  const program = parse(file, source);
  const relative = path.relative(process.cwd(), file);
  const where = (node: Node) => {
    const before = source.slice(0, node.start).split("\n");
    return `${relative}:${before.length}:${before.at(-1)!.length + 1}`;
  };
  const lineOf = (node: Node) => source.slice(0, node.start).split("\n").length;

  const imports = new Map<string, Import>();
  const importStatements: { statement: Node; specifiers: { local: string; imported: string }[] }[] = [];
  const units: Unit[] = [];
  const bindings = new Map<string, Unit>();
  const exports = new Map<string, { local: string; statement: Node }>();
  const others: { statement: Node; scanned: ReturnType<typeof scan> }[] = [];
  const addUnit = (statement: Node, declaration: Node, names: string[], kind: Unit["kind"]) => {
    const unit: Unit = { statement, declaration, names, kind, ...scan(declaration) };
    units.push(unit);
    for (const name of names) bindings.set(name, unit);
    return unit;
  };
  const declare = (statement: Node, declaration: Node): Unit | undefined => {
    if (declaration.declare) return undefined;
    switch (declaration.type) {
      case "VariableDeclaration": {
        const declared = (declaration.declarations as Node[]).map((declarator) =>
          addUnit(statement, declarator, bindingNames(declarator.id as Node), "variable"),
        );
        return { ...declared[0]!, names: declared.flatMap(({ names }) => names) };
      }
      case "FunctionDeclaration":
      case "ClassDeclaration":
        return declaration.id
          ? addUnit(
              statement,
              declaration,
              [(declaration.id as Node).name as string],
              declaration.type === "ClassDeclaration" ? "class" : "function",
            )
          : undefined;
      case "TSEnumDeclaration":
      case "TSModuleDeclaration":
        return addUnit(
          statement,
          declaration,
          (declaration.id as Node).type === "Identifier" ? [(declaration.id as Node).name as string] : [],
          "enum",
        );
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
        for (const { local, imported } of specifiers)
          imports.set(local, { spec: (statement.source as Node).value as string, imported, statement });
        importStatements.push({ statement, specifiers });
        break;
      }
      case "ExportNamedDeclaration": {
        if (statement.exportKind === "type") break;
        if (statement.declaration) {
          for (const name of declare(statement, statement.declaration as Node)?.names ?? [])
            exports.set(name, { local: name, statement });
          break;
        }
        if (statement.source) break;
        for (const specifier of statement.specifiers as Node[])
          if (specifier.exportKind !== "type")
            exports.set(nameOf(specifier.exported as Node), { local: nameOf(specifier.local as Node), statement });
        break;
      }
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
          if (!statement.declare) others.push({ statement, scanned: scan(statement) });
    }
  }

  // The lens factories as this module names them, and the bindings that are lenses.
  const factories = lensFactories(program.body as Node[], (call) => {
    throw new ExtractError(
      `${where(call as Node)}: scoped() takes the namespace as a string literal, like scoped('@acme/pkg'), so the build can read it`,
    );
  });
  if (factories.size === 0) return undefined;
  const lensKinds = lensBindings(program.body as Node[], factories);

  // Every view() must be the call a top-level lens binding's chain starts at.
  const bindingCalls = new Set([...lensKinds.values()].flatMap(({ call }) => (call ? [call] : [])));
  for (const { calls } of [...units, ...others.map(({ scanned }) => scanned)])
    for (const { node, callee } of calls)
      if (factoryOf(callee, factories) === "view" && !bindingCalls.has(node))
        throw new ExtractError(
          `${where(node)}: a lens is an exported top-level const whose value is a view(…) chain, and this view() isn't one: the build can't see it`,
        );

  /** Whether a `.rename()` binding renames, through other renames, a lens this module defines. */
  const isLocalRename = (local: string): boolean => {
    let node = unwrap(bindings.get(local)!.declaration.init as Node);
    while (node.type !== "Identifier")
      node = unwrap(
        (node.type === "CallExpression"
          ? node.callee
          : node.type === "TaggedTemplateExpression"
            ? node.tag
            : node.object) as Node,
      );
    const kind = lensKinds.get(node.name as string)?.kind;
    return kind === "view" || (kind === "renamed" && isLocalRename(node.name as string));
  };

  // The roots: exported lens and contract bindings, under their exported names.
  const roots: Root[] = [];
  const exportedLocals = new Set([...exports.values()].map(({ local }) => local));
  for (const [name, { local }] of exports) {
    const lens = lensKinds.get(local);
    if (!lens) continue;
    roots.push({
      name,
      kind:
        lens.kind === "renamed" && !isLocalRename(local) ? "renamed" : lens.kind === "contract" ? "contract" : "view",
      file,
      line: lineOf(bindings.get(local)!.statement),
    });
  }

  // What the roots read: top-level bindings and imports, transitively.
  const kept = new Set<Unit>();
  const keptLocals = new Set<string>();
  const keep = (local: string) => {
    if (imports.has(local)) {
      keptLocals.add(local);
      return;
    }
    const unit = bindings.get(local);
    if (!unit || kept.has(unit)) return;
    kept.add(unit);
    for (const name of unit.names) keptLocals.add(name);
    for (const { node, kind } of unit.hazards)
      throw new ExtractError(
        `${where(node)}: ${kind} in ${unit.names.join(", ")}, which a lens reads; the build can't evaluate it`,
      );
    if (unit.kind === "enum")
      throw new ExtractError(
        `${where(unit.statement)}: ${unit.names[0]}, which a lens reads, is an enum or namespace, which Node can't strip`,
      );
    for (const ref of unit.refs) if (!unit.names.includes(ref)) keep(ref);
  };
  for (const root of roots) keep(exports.get(root.name)!.local);

  for (const [name, lens] of lensKinds) {
    if (lens.kind === "contract" || exportedLocals.has(name)) continue;
    const unit = bindings.get(name)!;
    if (!kept.has(unit))
      throw new ExtractError(
        `${where(unit.statement)}: lens ${name} is neither exported nor used by an exported lens, so the build can't see it: export it`,
      );
    for (const other of [...units.filter((candidate) => candidate !== unit), ...others.map(({ scanned }) => scanned)])
      for (const { node, callee } of other.calls)
        if (callee.type === "Identifier" && callee.name === name)
          throw new ExtractError(
            `${where(node)}: lens ${name} is called here but not exported, and the build builds only exported lenses: export it`,
          );
  }

  // A statement the slice drops must not change what it keeps.
  const keptBindings = new Set([...keptLocals].filter((local) => !imports.has(local)));
  /** The local functions and bindings `refs` reach, through what each of them reads. */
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
  const refuseMutation = (statement: Node, refs: Iterable<string>, body: Node) => {
    for (const target of [body, ...[...reached(refs)].map((unit) => unit.declaration)]) {
      const mutation = mutationOf(target, keptLocals, target !== body);
      if (mutation)
        throw new ExtractError(
          `${where(statement)}: this top-level statement changes ${mutation.name}${target === body ? "" : ` (at ${where(mutation.node)})`}, which a lens reads, and the build drops it: change ${mutation.name} where it is declared, or move the lens to a module of its own`,
        );
    }
  };
  for (const { statement, scanned } of others) {
    const used = [...scanned.refs].find((ref) => keptBindings.has(ref));
    if (used !== undefined)
      throw new ExtractError(
        `${where(statement)}: this top-level statement uses ${used}, which a lens reads, and the build drops it: move it into a function, or the lens to a module of its own`,
      );
    refuseMutation(statement, scanned.refs, statement);
  }
  for (const unit of units)
    if (!kept.has(unit) && unit.kind !== "function" && unit.kind !== "enum")
      refuseMutation(unit.statement, unit.refs, unit.declaration);

  // A global a kept statement reads may come from an import the slice drops.
  const droppedImports = importStatements
    .filter(({ specifiers }) => !specifiers.some(({ local }) => keptLocals.has(local)))
    .map(({ statement }) => statement);
  if (droppedImports.length > 0)
    for (const unit of kept)
      for (const name of unit.free)
        if (!bindings.has(name) && !imports.has(name) && !BUILTINS.has(name))
          throw new ExtractError(
            `${where(unit.statement)}: ${unit.names.join(", ")} reads the global ${name}, and the build drops ${droppedImports.map((statement) => `import "${(statement.source as Node).value as string}"`).join(", ")}, which may set it: import what the lens reads instead`,
          );

  return { file, roots, slice: emit(source, kept, keptLocals, importStatements, exports, roots) };
}

/** The module with everything outside the slice blanked, so every kept line and column stays where it was. */
function emit(
  source: string,
  kept: ReadonlySet<Unit>,
  keptLocals: ReadonlySet<string>,
  importStatements: readonly { statement: Node; specifiers: readonly { local: string; imported: string }[] }[],
  exports: ReadonlyMap<string, { local: string; statement: Node }>,
  roots: readonly Root[],
): string {
  const out = source.replace(/[^\n]/g, " ").split("");
  /** Writes `text` over `start`–`end` on the range's first line, keeping every newline where it was. */
  const put = (start: number, end: number, text: string) => {
    const newline = source.indexOf("\n", start);
    const lineEnd = newline < 0 || newline > end ? end : newline;
    if (text.includes("\n")) {
      for (let i = start; i < end; i++) out[i] = source[i] === "\n" ? "\n" : (text[i - start] ?? " ");
      return;
    }
    for (let i = start; i < end; i++) if (source[i] !== "\n") out[i] = " ";
    if (lineEnd === start) {
      out[start] = text + (out[start] ?? "");
      return;
    }
    for (let i = 0; i < Math.min(text.length, lineEnd - start); i++) out[start + i] = text[i]!;
    if (text.length > lineEnd - start) out[lineEnd - 1] += text.slice(lineEnd - start);
  };
  const statements = new Set([...kept].map((unit) => unit.statement));
  const copy = (start: number, end: number) => put(start, end, source.slice(start, end));
  for (const statement of statements) {
    const declaration = (statement.type === "ExportNamedDeclaration" ? statement.declaration : statement) as Node;
    if (declaration.type !== "VariableDeclaration") {
      copy(statement.start, statement.end);
      continue;
    }
    // Only the declarators a lens reads, each where it was, with the commas between kept ones.
    const declarators = declaration.declarations as Node[];
    const keptDeclarators = new Set([...kept].map((unit) => unit.declaration));
    const last = declarators.reduce((found, declarator, i) => (keptDeclarators.has(declarator) ? i : found), -1);
    copy(statement.start, declarators[0]!.start);
    declarators.forEach((declarator, i) => {
      if (!keptDeclarators.has(declarator)) return;
      copy(declarator.start, i < last ? declarators[i + 1]!.start : declarator.end);
    });
    copy(declarators.at(-1)!.end, statement.end);
  }
  for (const { statement, specifiers } of importStatements) {
    const used = specifiers.filter(({ local }) => keptLocals.has(local));
    if (used.length === 0) continue;
    const from = ` from ${JSON.stringify((statement.source as Node).value)}${
      (statement.attributes as Node[] | undefined)?.length
        ? ` with { ${(statement.attributes as Node[]).map(({ start, end }) => source.slice(start, end)).join(", ")} }`
        : ""
    };`;
    const clauses = used.map(({ local, imported }) =>
      imported === "default"
        ? `import ${local}${from}`
        : imported === "*"
          ? `import * as ${local}${from}`
          : `import { ${imported === local ? local : `${IDENTIFIER.test(imported) ? imported : JSON.stringify(imported)} as ${local}`} }${from}`,
    );
    put(statement.start, statement.end, clauses.join(" "));
  }
  // `export { … }` lists keep only the roots they name.
  const lists = new Map<Node, string[]>();
  for (const { name } of roots) {
    const { local, statement } = exports.get(name)!;
    if (statements.has(statement)) continue;
    lists.set(statement, [...(lists.get(statement) ?? []), local === name ? name : `${local} as ${name}`]);
  }
  for (const [statement, names] of lists) put(statement.start, statement.end, `export { ${names.join(", ")} };`);
  return out.join("");
}
