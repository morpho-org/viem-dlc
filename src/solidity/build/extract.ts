/**
 * Finds the lenses written inline in a module and slices the module down to what they need, so the build
 * can evaluate them without running the rest of the module. Only the scanned module is sliced: whatever it
 * imports is loaded by Node as written, and runs whole.
 */
import { createRequire } from "node:module";
import path from "node:path";
import vm from "node:vm";

/** The module lenses are written with. */
export const SOLIDITY = "@morpho-org/viem-dlc/solidity";
const FACTORIES = new Set(["view", "struct", "contract"]);
const TYPE_KEYS = new Set([
  "typeAnnotation",
  "typeParameters",
  "typeArguments",
  "returnType",
  "superTypeArguments",
  "implements",
  "decorators",
]);
const TYPE_WRAPPERS = new Set([
  "TSAsExpression",
  "TSSatisfiesExpression",
  "TSNonNullExpression",
  "TSTypeAssertion",
  "TSInstantiationExpression",
  "ParenthesizedExpression",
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

/** An ESTree node, as oxc-parser gives it. */
type Node = { type: string; start: number; end: number; [key: string]: unknown };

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

const unwrap = (node: Node): Node => (TYPE_WRAPPERS.has(node.type) ? unwrap(node.expression as Node) : node);

const nameOf = (node: Node) => (node.type === "Identifier" ? (node.name as string) : (node.value as string));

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
 * names (an over-approximation, since it ignores shadowing), the constructs a slice can't evaluate, and
 * the identifiers it reads that nothing in it declares.
 */
function scan(root: Node) {
  const refs = new Set<string>();
  const free = new Set<string>();
  const hazards: Hazard[] = [];
  const calls: { node: Node; callee: string }[] = [];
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
        refs.add(name);
        if (!declared(name)) free.add(name);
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
        if (callee.type === "Identifier") {
          calls.push({ node, callee: callee.name as string });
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
        continue;
      }
      if (isFunction && childKey === "params") continue;
      walk(child);
    }
    if (isFunction) scopes.pop();
  };
  walk(root);
  return { refs, free, hazards, calls };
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
      case "VariableDeclaration":
        return addUnit(
          statement,
          declaration,
          (declaration.declarations as Node[]).flatMap((declarator) => bindingNames(declarator.id as Node)),
          "variable",
        );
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

  // The lens factories as this module names them: `view`, an alias, or a namespace's member.
  const factories = new Map<string, string>();
  for (const [local, { spec, imported }] of imports)
    if (spec === SOLIDITY && (imported === "*" || FACTORIES.has(imported))) factories.set(local, imported);
  if (factories.size === 0) return undefined;
  const factoryOf = (callee: Node): string | undefined => {
    const inner = unwrap(callee);
    if (inner.type === "Identifier") {
      const factory = factories.get(inner.name as string);
      return factory === "*" ? undefined : factory;
    }
    if (inner.type === "MemberExpression" && !inner.computed && unwrap(inner.object as Node).type === "Identifier")
      return factories.get(unwrap(inner.object as Node).name as string) === "*"
        ? ((inner.property as Node).name as string)
        : undefined;
    return undefined;
  };

  // A lens binding's initializer is a chain from a view() call, or a .rename() of another lens binding or an import.
  const lensKinds = new Map<string, { kind: "view" | "contract" | "renamed"; call?: Node }>();
  const chainOf = (init: Node): { kind: "view" | "contract" | "renamed"; call?: Node } | undefined => {
    let renamed = false;
    for (let node = unwrap(init); ; ) {
      if (node.type === "TaggedTemplateExpression") node = unwrap(node.tag as Node);
      else if (node.type === "CallExpression") {
        const factory = factoryOf(node.callee as Node);
        if (factory === "view" || factory === "contract") return { kind: factory, call: node };
        if (factory) return undefined;
        node = unwrap(node.callee as Node);
      } else if (node.type === "MemberExpression" && !node.computed) {
        if ((node.property as Node).name === "rename") renamed = true;
        node = unwrap(node.object as Node);
      } else if (node.type === "Identifier") {
        const name = node.name as string;
        if (!renamed) return undefined;
        if (lensKinds.get(name)?.kind === "view" || lensKinds.get(name)?.kind === "renamed") return { kind: "renamed" };
        if (imports.has(name) && !factories.has(name)) return { kind: "renamed" };
        return undefined;
      } else return undefined;
    }
  };
  for (let changed = true; changed; ) {
    changed = false;
    for (const unit of units) {
      if (unit.kind !== "variable" || unit.declaration.kind !== "const") continue;
      for (const declarator of unit.declaration.declarations as Node[]) {
        const id = declarator.id as Node;
        if (id.type !== "Identifier" || lensKinds.has(id.name as string) || !declarator.init) continue;
        const chain = chainOf(declarator.init as Node);
        if (chain) {
          lensKinds.set(id.name as string, chain);
          changed = true;
        }
      }
    }
  }

  // Every view() must be the call a top-level lens binding's chain starts at.
  const bindingCalls = new Set([...lensKinds.values()].flatMap(({ call }) => (call ? [call] : [])));
  const findViews = (node: Node) => {
    if (node.type === "CallExpression" && factoryOf(node.callee as Node) === "view" && !bindingCalls.has(node))
      throw new ExtractError(
        `${where(node)}: a lens is an exported top-level const whose value is a view(…) chain, and this view() isn't one: the build can't see it`,
      );
    for (const [, child] of childNodes(node, false)) findViews(child);
  };
  findViews(program);

  /** Whether a `.rename()` binding renames, through other renames, a lens this module defines. */
  const isLocalRename = (local: string): boolean => {
    let node = unwrap(
      (bindings.get(local)!.declaration.declarations as Node[]).find((d) => (d.id as Node).name === local)!
        .init as Node,
    );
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
        if (callee === name)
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
  const put = (start: number, end: number, text: string) => {
    for (let i = 0; i < Math.min(text.length, end - start); i++) out[start + i] = text[i]!;
    if (text.length > end - start) out[end - 1] += text.slice(end - start);
  };
  const statements = new Set([...kept].map((unit) => unit.statement));
  for (const { start, end } of statements) put(start, end, source.slice(start, end));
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
