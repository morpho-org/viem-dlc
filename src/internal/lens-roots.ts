/**
 * Which top-level bindings of a module are lenses, read from its ESTree AST alone. The lens build and the
 * lint rules share it, so they agree on what a lens is; it imports nothing, so neither pulls in the other.
 */

/** An ESTree node, as oxc-parser, ESLint and oxlint give it. */
export type EstreeNode = { type: string; [key: string]: unknown };

/** The module lenses are written with. */
export const SOLIDITY = "@morpho-org/viem-dlc/solidity";
const FACTORIES = new Set(["view", "struct", "contract", "scoped"]);

/** Expressions that only wrap another, for the types or the grouping. */
export const TYPE_WRAPPERS = new Set([
  "TSAsExpression",
  "TSSatisfiesExpression",
  "TSNonNullExpression",
  "TSTypeAssertion",
  "TSInstantiationExpression",
  "ParenthesizedExpression",
]);

export const unwrap = <node extends EstreeNode>(node: node): node =>
  TYPE_WRAPPERS.has(node.type) ? unwrap(node.expression as node) : node;

/** An identifier's name, or a string literal's value where a name may be one (`import { "a b" as c }`). */
export const nameOf = (node: EstreeNode) =>
  node.type === "Identifier" ? (node.name as string) : (node.value as string);

/**
 * The lens factories a module imports or makes, by local name: `view`, `struct`, `contract` or `scoped`,
 * `*` for a namespace import, and `view` for a top-level `const view = scoped('@acme/pkg')`. A `scoped()`
 * whose argument isn't a string literal is passed to `onUnliteral`.
 */
export function lensFactories(
  body: readonly EstreeNode[],
  onUnliteral: (call: EstreeNode) => void = () => {},
): Map<string, string> {
  const factories = new Map<string, string>();
  for (const statement of body) {
    if (statement.type !== "ImportDeclaration" || statement.importKind === "type") continue;
    if ((statement.source as EstreeNode).value !== SOLIDITY) continue;
    for (const specifier of statement.specifiers as EstreeNode[]) {
      if (specifier.importKind === "type") continue;
      const local = (specifier.local as EstreeNode).name as string;
      if (specifier.type === "ImportNamespaceSpecifier") factories.set(local, "*");
      else if (specifier.type === "ImportSpecifier") {
        const imported = nameOf(specifier.imported as EstreeNode);
        if (FACTORIES.has(imported)) factories.set(local, imported);
      }
    }
  }
  if (factories.size === 0) return factories;
  for (const statement of body) {
    const declaration =
      statement.type === "ExportNamedDeclaration" ? (statement.declaration as EstreeNode | null) : statement;
    if (declaration?.type !== "VariableDeclaration" || declaration.kind !== "const") continue;
    for (const declarator of declaration.declarations as EstreeNode[]) {
      const id = declarator.id as EstreeNode;
      const init = declarator.init ? unwrap(declarator.init as EstreeNode) : undefined;
      if (id.type !== "Identifier" || init?.type !== "CallExpression") continue;
      if (factoryOf(init.callee as EstreeNode, factories) !== "scoped") continue;
      const [namespace] = init.arguments as EstreeNode[];
      const literal =
        (namespace?.type === "Literal" && typeof namespace.value === "string") ||
        (namespace?.type === "TemplateLiteral" && (namespace.expressions as unknown[]).length === 0);
      if (!literal) onUnliteral(init);
      factories.set(id.name as string, "view");
    }
  }
  return factories;
}

/** The factory a call's callee names: `view(…)`, `lens(…)` for an alias, or `sol.view(…)`. */
export function factoryOf(callee: EstreeNode, factories: ReadonlyMap<string, string>): string | undefined {
  const inner = unwrap(callee);
  if (inner.type === "Identifier") {
    const factory = factories.get(inner.name as string);
    return factory === "*" ? undefined : factory;
  }
  if (inner.type === "MemberExpression" && !inner.computed) {
    const object = unwrap(inner.object as EstreeNode);
    if (object.type === "Identifier" && factories.get(object.name as string) === "*")
      return (inner.property as EstreeNode).name as string;
  }
  return undefined;
}

/**
 * What a top-level const's value is: a `view(…)` chain, a `contract(…)`, or a `.rename()` of a lens binding
 * or an import (`renamed`, which may turn out not to be a lens); `call` is the factory call it starts at.
 */
export type LensChain = { kind: "view" | "contract" | "renamed"; call?: EstreeNode };

/**
 * The module's lens bindings by local name: every top-level `const` whose value is a lens chain. A
 * `.rename()` counts when it renames a lens binding, or an import that isn't a factory.
 */
export function lensBindings(
  body: readonly EstreeNode[],
  factories: ReadonlyMap<string, string>,
): Map<string, LensChain> {
  const imports = new Set<string>();
  const declarators: EstreeNode[] = [];
  for (const statement of body) {
    if (statement.type === "ImportDeclaration" && statement.importKind !== "type")
      for (const specifier of statement.specifiers as EstreeNode[])
        if (specifier.importKind !== "type") imports.add((specifier.local as EstreeNode).name as string);
    const declaration =
      statement.type === "ExportNamedDeclaration" ? (statement.declaration as EstreeNode | null) : statement;
    if (declaration?.type === "VariableDeclaration" && declaration.kind === "const" && !declaration.declare)
      for (const declarator of declaration.declarations as EstreeNode[])
        if ((declarator.id as EstreeNode).type === "Identifier" && declarator.init) declarators.push(declarator);
  }
  const bindings = new Map<string, LensChain>();
  const chainOf = (init: EstreeNode): LensChain | undefined => {
    let renamed = false;
    for (let node = unwrap(init); ; ) {
      if (node.type === "TaggedTemplateExpression") node = unwrap(node.tag as EstreeNode);
      else if (node.type === "CallExpression") {
        const factory = factoryOf(node.callee as EstreeNode, factories);
        if (factory === "view" || factory === "contract") return { kind: factory, call: node };
        if (factory) return undefined;
        node = unwrap(node.callee as EstreeNode);
      } else if (node.type === "MemberExpression" && !node.computed) {
        if ((node.property as EstreeNode).name === "rename") renamed = true;
        node = unwrap(node.object as EstreeNode);
      } else if (node.type === "Identifier") {
        const name = node.name as string;
        if (!renamed) return undefined;
        const kind = bindings.get(name)?.kind;
        if (kind === "view" || kind === "renamed") return { kind: "renamed" };
        return imports.has(name) && !factories.has(name) ? { kind: "renamed" } : undefined;
      } else return undefined;
    }
  };
  for (let changed = true; changed; ) {
    changed = false;
    for (const declarator of declarators) {
      const name = (declarator.id as EstreeNode).name as string;
      if (bindings.has(name)) continue;
      const chain = chainOf(declarator.init as EstreeNode);
      if (chain) {
        bindings.set(name, chain);
        changed = true;
      }
    }
  }
  return bindings;
}

/** The module's own exports by exported name: `export const a`, and `export { a as b }` without a source. */
export function localExports(body: readonly EstreeNode[]): Map<string, { local: string; statement: EstreeNode }> {
  const exports = new Map<string, { local: string; statement: EstreeNode }>();
  for (const statement of body) {
    if (statement.type !== "ExportNamedDeclaration" || statement.exportKind === "type" || statement.source) continue;
    const declaration = statement.declaration as EstreeNode | null;
    if (declaration?.type === "VariableDeclaration")
      for (const declarator of declaration.declarations as EstreeNode[]) {
        const id = declarator.id as EstreeNode;
        if (id.type === "Identifier") exports.set(id.name as string, { local: id.name as string, statement });
      }
    else if (declaration?.id)
      exports.set((declaration.id as EstreeNode).name as string, {
        local: (declaration.id as EstreeNode).name as string,
        statement,
      });
    for (const specifier of (statement.specifiers as EstreeNode[] | undefined) ?? [])
      if (specifier.exportKind !== "type")
        exports.set(nameOf(specifier.exported as EstreeNode), {
          local: nameOf(specifier.local as EstreeNode),
          statement,
        });
  }
  return exports;
}
