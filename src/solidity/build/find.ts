/**
 * Find: the lenses of one module.
 *
 * A lens is `contract(name, functions, options?).implementation({ … })` where `contract` is imported
 * from the package directly, at any nesting depth. Its parts are literals written
 * in place, and anything else is a located error.
 *
 * What `contract` is bound to is read from the scope analysis, not from its spelling: where a parameter
 * or a local is named like the imported `contract`, or like the namespace it is read off, the call is
 * ordinary code and is left as it is.
 *
 * Every other use of the package's `contract` is a located error: a declaration kept in a variable and
 * implemented later, `contract` passed around or exported under another name, or read off the package's
 * namespace in any way but `namespace.contract`, would not be compiled, and would throw on first use.
 * The namespace itself is only ever the object of `namespace.name`, so no such read goes unseen, and
 * no module passes the package's names on with `export *`, which the parse refuses.
 *
 * The package is loaded by an import declaration, which is where its `contract` is seen. A module that
 * loads it when it runs, with `import("…")` or `require("…")`, can take `contract` from what that gives,
 * so loading it that way is a located error whatever is done with the result.
 *
 * A type alias or an interface named like the import is erased by a compiler, and hides nothing. A
 * declaration of the same name that may be a value, such as a namespace, leaves a use the scope analysis
 * cannot tell from the package's: that use is a located error too.
 */

import type { Span } from "oxc-parser";

import { type AnyNode, is, keyName, unwrap, walk } from "./ast.js";
import { MENTIONS_PACKAGE, SOLIDITY_SPECIFIER } from "./builtins.js";
import { fail, failOnExtraArgument } from "./errors.js";
import { refusedName } from "./names.js";
import { boundTo } from "./scopes.js";
import type { LensSite, SourceModule } from "./types.js";

/** True when a module's text can hold a lens. Checked before parsing, so other files cost nothing. */
export const mentionsPackage = (code: string): boolean => MENTIONS_PACKAGE.test(code);

const NOT_A_LENS =
  "contract is written in one expression with its implementation, as contract(name, functions).implementation({ … }): used in any other way, a lens is not compiled";

const NOT_A_LENS_CALL =
  "lens is called in place with its one method, as const name = lens({ method(x: uint256): uint256 { … } }): used in any other way, a lens is not compiled";

const ONE_METHOD =
  "a lens has exactly one method, written as a method: const name = lens({ method(x: uint256): uint256 { … } })";

const LOADED_AT_RUN_TIME = `this loads the package when the module runs, where a contract taken from it is not seen, and a lens written with it is not compiled. Import the package's names with an import declaration, as import { contract } from "${SOLIDITY_SPECIFIER}"`;

/**
 * The module a node loads when it runs, where the specifier is written in place: `import("…")`,
 * `require("…")` and `import name = require("…")`. Undefined for any other node, and for a specifier
 * that is computed.
 */
const loadedAtRunTime = (node: AnyNode): string | undefined => {
  const written = is(node, "ImportExpression")
    ? node.source
    : is(node, "TSExternalModuleReference")
      ? node.expression
      : is(node, "CallExpression") && unwrap(node.callee).name === "require"
        ? node.arguments[0]
        : undefined;
  const specifier = written && unwrap(written);
  // A template without a substitution is a string. With one, the joined text holds what no specifier does.
  return is(specifier, "TemplateLiteral")
    ? specifier.quasis.map((quasi) => quasi.value.cooked).join("\0")
    : keyName(specifier);
};

/**
 * The site of the call lens(…) that initializes the const `name`: its one method is the entry point, and
 * the object given before it, when there is one, lists the immutables the lens captures. The const names
 * the contract. Solidity gives no function the name of its contract, so where the method is named like
 * the const, the contract is the const's name followed by `Lens`.
 */
export function lensCall(
  module: SourceModule,
  node: Span & { readonly arguments: readonly Span[] },
  name: string,
): LensSite {
  const written = node.arguments.map(unwrap);
  const [captures, literal] = written.length > 1 ? written : [undefined, written[0]];
  if (captures && !is(captures, "ObjectExpression"))
    return fail(
      module,
      captures,
      "the captures of a lens are an object literal written in place, which lists its immutables: lens({ vault }, { … })",
      name,
    );
  if (!is(literal, "ObjectExpression"))
    return fail(module, literal ?? node, "lens(…) takes an object literal written in place, with one method", name);
  failOnExtraArgument(module, node, 2, "lens(…)", name);
  const [property, second] = literal.properties;
  if (!property || second) return fail(module, second ?? literal, ONE_METHOD, name);
  if (is(property, "SpreadElement"))
    return fail(
      module,
      property,
      "a lens cannot spread another object into its methods: its one method is written in place",
      name,
    );
  if (property.computed)
    return fail(
      module,
      property.key,
      "the method of a lens has a plain name, not a computed key: the name is the entry point's",
      name,
    );
  if (property.kind !== "init")
    return fail(module, property, "the method of a lens is a method, not a getter or a setter", name);
  const fn = property.value as unknown as AnyNode;
  if (!property.method || !is(fn, "FunctionExpression"))
    return fail(
      module,
      property,
      "the method of a lens is written as a method, name(x: uint256): uint256 { … }, not as an arrow function, a function expression or another value under a key",
      name,
    );
  if (fn.async || fn.generator)
    return fail(module, property, "the method of a lens cannot be async or a generator", name);
  const key = keyName(property.key);
  if (key === undefined) return fail(module, property.key, "the method of a lens has a plain name", name);
  return {
    node: node as never,
    declaration: node as never,
    name: key === name ? `${name}Lens` : name,
    functions: literal,
    options: undefined,
    implementation: literal,
    method: { name: key, key: property.key, function: fn, captures },
  };
}

export function find(module: SourceModule): LensSite[] {
  const sites: LensSite[] = [];
  const program = module.program as unknown as AnyNode;

  /** The export of the package a name is bound to where it is written: `"*"` for a namespace import. */
  const imported = (node: AnyNode): string | undefined => {
    const bound = is(node, "Identifier") || is(node, "JSXIdentifier") ? boundTo(module, node) : undefined;
    if (bound?.kind !== "module") return undefined;
    const binding = bound.binding ?? module.bindings.get(node.name as string);
    if (binding?.kind !== "import" || binding.source !== SOLIDITY_SPECIFIER) return undefined;
    if (bound.binding) return binding.imported;
    // The module declares the name of this import again, so the use may or may not be the package's.
    return fail(
      module,
      node,
      `"${binding.name}" is imported from the package and declared again in this module, so what a use of it names cannot be told, and a lens written with it may not be compiled. Give the other declaration another name`,
    );
  };
  /** The namespace import of the package that `node` reads `name` off, when it is written `namespace.name`. */
  const namespaceOf = (node: AnyNode, name?: string): AnyNode | undefined => {
    if (!is(node, "MemberExpression") || node.computed || (name !== undefined && node.property.name !== name))
      return undefined;
    const object = unwrap(node.object);
    return imported(object) === "*" ? object : undefined;
  };

  /** What each initializer initializes: the declarator, and the kind of its declaration. */
  const initializes = new Map<AnyNode, { readonly id: AnyNode; readonly kind: string }>();
  walk(program, (node) => {
    if (!is(node, "VariableDeclaration")) return;
    for (const declarator of node.declarations)
      if (declarator.init)
        initializes.set(unwrap(declarator.init), { id: declarator.id as unknown as AnyNode, kind: node.kind });
  });

  /** The site of a call of `lens`, which is the direct initializer of a const. */
  const lensSite = (node: AnyNode & { readonly arguments: readonly Span[] }): LensSite => {
    const owner = initializes.get(node);
    if (owner?.kind !== "const" || !is(owner.id, "Identifier"))
      return fail(
        module,
        node,
        "lens(…) is the direct initializer of a const, whose name is the contract's: const name = lens({ … })",
      );
    const name = owner.id.name;
    const refused = refusedName(name);
    if (refused) return fail(module, owner.id, refused);
    return lensCall(module, node, name);
  };

  /** The uses of `contract` and of `lens` that are the start of a lens. */
  const used = new Set<AnyNode>();
  walk(program, (node) => {
    if (!is(node, "CallExpression")) return;
    const callee = unwrap(node.callee);
    if (imported(callee) === "lens" || namespaceOf(callee, "lens")) {
      used.add(callee);
      sites.push(lensSite(node as never));
      return;
    }
    if (!is(callee, "MemberExpression") || callee.computed || callee.property.name !== "implementation") return;
    const declaration = unwrap(callee.object);
    if (!is(declaration, "CallExpression")) return;
    const factory = unwrap(declaration.callee);
    if (imported(factory) !== "contract" && !namespaceOf(factory, "contract")) return;
    used.add(factory);

    const [nameNode, functionsNode, optionsNode] = declaration.arguments.map(unwrap);
    if (!is(nameNode, "Literal") || typeof nameNode.value !== "string")
      return fail(
        module,
        nameNode ?? declaration,
        "the first argument of contract(…) must be a string literal: the lens's name",
      );
    const name = nameNode.value;
    const refused = refusedName(name);
    if (refused) return fail(module, nameNode, refused);
    if (!is(functionsNode, "ObjectExpression"))
      return fail(
        module,
        functionsNode ?? declaration,
        "the second argument of contract(…) must be an object literal written in place: the entry points' signatures",
        name,
      );
    if (optionsNode !== undefined && !is(optionsNode, "ObjectExpression"))
      return fail(
        module,
        optionsNode,
        "the third argument of contract(…) must be an object literal written in place",
        name,
      );
    const implementation = node.arguments[0] && unwrap(node.arguments[0]);
    if (!is(implementation, "ObjectExpression"))
      return fail(module, implementation ?? node, ".implementation(…) takes an object literal written in place", name);
    failOnExtraArgument(module, declaration, 3, "contract(…)", name);
    failOnExtraArgument(module, node, 1, ".implementation(…)", name);

    sites.push({ node, declaration, name, functions: functionsNode, options: optionsNode, implementation });
  });

  /** The reads of the package's namespace that are written `namespace.name`. */
  const namespaceReads = new Set<AnyNode>();
  walk(program, (node) => {
    if (loadedAtRunTime(node) === SOLIDITY_SPECIFIER) fail(module, node, LOADED_AT_RUN_TIME);
    // `export { contract } from "…"` hands the package's contract to another module, where it is not found.
    if (is(node, "ExportNamedDeclaration") && node.source?.value === SOLIDITY_SPECIFIER && node.exportKind !== "type")
      for (const specifier of node.specifiers)
        if (specifier.exportKind !== "type" && keyName(specifier.local) === "contract")
          fail(module, specifier, NOT_A_LENS);
        else if (specifier.exportKind !== "type" && keyName(specifier.local) === "lens")
          fail(module, specifier, NOT_A_LENS_CALL);
    const namespace = namespaceOf(node);
    if (namespace) {
      namespaceReads.add(namespace);
      if (namespaceOf(node, "contract") && !used.has(node)) fail(module, node, NOT_A_LENS);
      if (namespaceOf(node, "lens") && !used.has(node)) fail(module, node, NOT_A_LENS_CALL);
    }
    const name = imported(node);
    if (name === "contract" && !used.has(node)) fail(module, node, NOT_A_LENS);
    if (name === "lens" && !used.has(node)) fail(module, node, NOT_A_LENS_CALL);
    if (name === "*" && !namespaceReads.has(node))
      fail(
        module,
        node,
        "a namespace import of the package is only read as namespace.name: read in any other way, a contract taken from it is not seen, and its lens is not compiled",
      );
  });
  return sites;
}
