import { parseSync } from "oxc-parser";

export const SOLIDITY = "@morpho-org/viem-dlc/solidity";
const LENS_FACTORIES = new Set(["view", "struct", "contract"]);
const TYPE_KEYS = new Set(["typeAnnotation", "typeParameters", "typeArguments", "returnType", "superTypeArguments", "implements"]);
const TYPE_WRAPPERS = new Set(["TSAsExpression", "TSSatisfiesExpression", "TSNonNullExpression", "TSTypeAssertion", "TSInstantiationExpression"]);

export class ExtractError extends Error {}

/** Line and column of a UTF-16 offset, for messages. */
export const where = (file, source, offset) => {
  const before = source.slice(0, offset).split("\n");
  return `${file}:${before.length}:${before.at(-1).length + 1}`;
};

/**
 * The value references a top-level statement makes: every identifier outside type positions, property keys
 * and member names (an over-approximation, since it ignores shadowing), plus the members each name is read
 * through (for `import * as ns`) and the constructs a slice can't evaluate.
 */
function references(root) {
  const refs = new Set();
  const members = new Map();
  const hazards = [];
  const use = (name, member) => {
    refs.add(name);
    const known = members.get(name);
    if (member === undefined || known === "*") members.set(name, "*");
    else members.set(name, (known ?? new Set()).add(member));
  };
  const walk = (node, parent, key) => {
    if (!node || typeof node.type !== "string") return;
    if (TYPE_WRAPPERS.has(node.type)) return walk(node.expression, node, "expression");
    if (node.type.startsWith("TS")) {
      if (node.type === "TSEnumDeclaration" || node.type === "TSModuleDeclaration") hazards.push({ node, kind: "enum or namespace" });
      return;
    }
    switch (node.type) {
      case "Identifier":
        if (parent?.type === "MemberExpression" && key === "object" && !parent.computed) use(node.name, parent.property.name);
        else use(node.name);
        return;
      case "JSXIdentifier":
        hazards.push({ node, kind: "JSX" });
        return;
      case "JSXElement":
      case "JSXFragment":
        hazards.push({ node, kind: "JSX" });
        break;
      case "ImportExpression":
        hazards.push({ node, kind: "dynamic import()" });
        break;
      case "CallExpression":
        if (node.callee.type === "Identifier" && node.callee.name === "require") hazards.push({ node, kind: "require()" });
        break;
      case "MetaProperty":
        return;
    }
    for (const [childKey, child] of Object.entries(node)) {
      if (TYPE_KEYS.has(childKey) || childKey === "decorators") continue;
      if (!node.computed && childKey === "property" && node.type === "MemberExpression") continue;
      if (!node.computed && childKey === "key" && /^(Property|MethodDefinition|PropertyDefinition|AccessorProperty)$/.test(node.type)) continue;
      if (childKey === "label") continue;
      if (Array.isArray(child)) for (const item of child) walk(item, node, childKey);
      else if (child && typeof child === "object") walk(child, node, childKey);
    }
  };
  walk(root);
  return { refs, members, hazards };
}

const bindingNames = (pattern, names = []) => {
  if (!pattern) return names;
  switch (pattern.type) {
    case "Identifier": names.push(pattern.name); break;
    case "ObjectPattern": for (const p of pattern.properties) bindingNames(p.type === "RestElement" ? p.argument : p.value, names); break;
    case "ArrayPattern": for (const p of pattern.elements) bindingNames(p, names); break;
    case "RestElement": bindingNames(pattern.argument, names); break;
    case "AssignmentPattern": bindingNames(pattern.left, names); break;
  }
  return names;
};

const nameOf = (node) => (node.type === "Identifier" ? node.name : node.value);

/** What a function returns, when it is a single expression or ends in one `return`. */
function returned(fn) {
  if (fn.body?.type !== "BlockStatement") return fn.body;
  const last = fn.body.body.at(-1);
  return last?.type === "ReturnStatement" ? last.argument : undefined;
}

/** The identifier an initializer chain starts from: `view` in view('…').using({…})`…`, `x` in x.rename({…}). */
function chainRoot(node) {
  for (;;) {
    switch (node?.type) {
      case "TaggedTemplateExpression": node = node.tag; break;
      case "CallExpression":
        node = node.callee;
        if (/^(ArrowFunctionExpression|FunctionExpression|FunctionDeclaration)$/.test(node.type)) node = returned(node);
        break;
      case "MemberExpression": if (node.object.type === "Identifier") return { name: node.object.name, member: node.property.name }; node = node.object; break;
      case "ParenthesizedExpression":
      case "TSAsExpression":
      case "TSSatisfiesExpression":
      case "TSNonNullExpression": node = node.expression; break;
      case "Identifier": return { name: node.name };
      default: return undefined;
    }
  }
}

/** One module's top-level structure: imports, exports, declarations and the other statements. */
export function analyze(file, source) {
  const { program, errors } = parseSync(file, source, { sourceType: "module" });
  if (errors.length > 0) throw new ExtractError(`${file}: ${errors[0].message}`);
  const imports = new Map(); // local -> { spec, imported, statement }
  const importStatements = [];
  const units = []; // { statement, names, refs, members, hazards, kind }
  const bindings = new Map(); // local -> unit
  const exports = new Map(); // exported -> { local } | { spec, imported, statement }
  const stars = []; // { spec, statement }
  const others = []; // statements that declare nothing
  const bareImports = [];
  const addUnit = (statement, declaration, names, kind) => {
    const unit = { statement, declaration, names, kind, ...references(declaration) };
    units.push(unit);
    for (const name of names) bindings.set(name, unit);
    return unit;
  };
  const declare = (statement, declaration) => {
    switch (declaration.type) {
      case "VariableDeclaration":
        return addUnit(statement, declaration, declaration.declarations.flatMap((d) => bindingNames(d.id)), "variable");
      case "FunctionDeclaration":
      case "ClassDeclaration":
        return declaration.id && !declaration.declare ? addUnit(statement, declaration, [declaration.id.name], "function") : undefined;
      case "TSEnumDeclaration":
      case "TSModuleDeclaration":
        return declaration.declare ? undefined : addUnit(statement, declaration, declaration.id.type === "Identifier" ? [declaration.id.name] : [], "enum");
      default:
        return undefined; // types, interfaces, `declare`
    }
  };
  for (const statement of program.body) {
    switch (statement.type) {
      case "ImportDeclaration": {
        if (statement.importKind === "type") break;
        if (statement.specifiers.length === 0) { bareImports.push(statement); break; }
        const specifiers = [];
        for (const s of statement.specifiers) {
          if (s.importKind === "type") continue;
          const imported = s.type === "ImportDefaultSpecifier" ? "default" : s.type === "ImportNamespaceSpecifier" ? "*" : nameOf(s.imported);
          imports.set(s.local.name, { spec: statement.source.value, imported, statement });
          specifiers.push({ local: s.local.name, imported });
        }
        importStatements.push({ statement, specifiers });
        break;
      }
      case "ExportNamedDeclaration": {
        if (statement.exportKind === "type") break;
        if (statement.declaration) {
          const unit = declare(statement, statement.declaration);
          for (const name of unit?.names ?? []) exports.set(name, { local: name });
          break;
        }
        for (const s of statement.specifiers) {
          if (s.exportKind === "type") continue;
          exports.set(nameOf(s.exported), statement.source
            ? { spec: statement.source.value, imported: nameOf(s.local), statement }
            : { local: nameOf(s.local), statement });
        }
        break;
      }
      case "ExportDefaultDeclaration": {
        const d = statement.declaration;
        if ((d.type === "FunctionDeclaration" || d.type === "ClassDeclaration") && d.id) {
          declare(statement, d);
          exports.set("default", { local: d.id.name });
        } else if (!d.type.startsWith("TSInterface")) {
          addUnit(statement, d, ["*default*"], "default");
          exports.set("default", { local: "*default*" });
        }
        break;
      }
      case "ExportAllDeclaration":
        if (statement.exportKind === "type") break;
        if (statement.exported) exports.set(nameOf(statement.exported), { spec: statement.source.value, imported: "*", statement });
        else stars.push({ spec: statement.source.value, statement });
        break;
      default:
        if (!declare(statement, statement)) {
          if (!/^TS(TypeAlias|Interface)Declaration$/.test(statement.type) && !statement.declare)
            others.push({ statement, ...references(statement) });
        }
    }
  }

  // Lens bindings: initializer chains rooted in the solidity factories, or in another lens binding (`x.rename`).
  const factories = new Map(); // local -> factory name, or "*" for a namespace
  for (const [local, { spec, imported }] of imports)
    if (spec === SOLIDITY && (imported === "*" || LENS_FACTORIES.has(imported))) factories.set(local, imported);
  const lensKinds = new Map(); // local -> "view" | "struct" | "contract"
  const helpers = new Map(); // a local function returning a lens -> that lens's kind
  for (let changed = true; changed; ) {
    changed = false;
    for (const unit of units) {
      if (unit.kind !== "variable" && unit.kind !== "function") continue;
      for (const d of unit.kind === "function" ? [{ id: unit.declaration.id, init: { type: "CallExpression", callee: unit.declaration } }] : unit.declaration.declarations) {
        if (d.id?.type !== "Identifier" || lensKinds.has(d.id.name) || helpers.has(d.id.name)) continue;
        // A helper that returns a lens is a factory of that kind: `const erc20Lens = (fn) => view(…)…`.
        const isHelper = unit.kind === "function" || d.init?.type === "ArrowFunctionExpression" || d.init?.type === "FunctionExpression";
        const init = isHelper && unit.kind !== "function" ? { type: "CallExpression", callee: d.init } : d.init;
        const root = chainRoot(init);
        if (!root) continue;
        const factory = factories.get(root.name);
        const kind = factory === "*" ? (LENS_FACTORIES.has(root.member) ? root.member : undefined) : factory ?? lensKinds.get(root.name) ?? helpers.get(root.name);
        if (kind) { (isHelper ? helpers : lensKinds).set(d.id.name, kind); changed = true; }
      }
    }
  }
  const defaultUnit = bindings.get("*default*");
  if (defaultUnit) {
    const root = chainRoot(defaultUnit.declaration);
    if (root && (factories.has(root.name) || lensKinds.has(root.name)))
      throw new ExtractError(`${where(file, source, defaultUnit.statement.start)}: export each lens by name, not as the default export`);
  }
  // Every view() call, so the extractor can refuse one no root reaches instead of silently not building it.
  const viewCalls = [];
  const findViews = (node, statement) => {
    if (!node || typeof node.type !== "string") return;
    if (node.type === "CallExpression") {
      const c = node.callee;
      if ((c.type === "Identifier" && factories.get(c.name) === "view") || (c.type === "MemberExpression" && c.object.type === "Identifier" && factories.get(c.object.name) === "*" && c.property.name === "view"))
        viewCalls.push({ node, statement });
    }
    for (const child of Object.values(node))
      if (Array.isArray(child)) for (const item of child) findViews(item, statement);
      else if (child && typeof child === "object") findViews(child, statement);
  };
  if (factories.size > 0) for (const statement of program.body) findViews(statement, statement);
  return { file, source, viewCalls, imports, importStatements, units, bindings, exports, stars, others, bareImports, factories, lensKinds };
}
