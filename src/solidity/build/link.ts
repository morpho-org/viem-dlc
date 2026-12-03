/**
 * Link: what a name written in a module is, followed through imports to the binding that declares it.
 *
 * A name resolves to a module-level binding: a package export, or a declaration of the module, or an
 * import of one of those, followed through re-exports, `export *` and namespace imports with the host's
 * resolver. Modules are read and parsed, and never run. Anything else is a located error.
 *
 * What a name is bound to where it is written is read from the scope analysis of its module. A name
 * bound to a module-level binding the transform does not read is an error, and never a global.
 *
 * An `export *` is followed only where it is the one `export *` of its module that offers the name.
 * How a JavaScript engine links two that offer it is not worked out here: the import is refused.
 *
 * What the binding declares is the caller's to say, through `declarationOf`: the resolver reads the whole
 * declaration, and the lint rule only what kind of binding it is. Both follow a name the same way.
 */
import type { Span } from "oxc-parser";

import { type AnyNode, is, unwrap } from "./ast.js";
import {
  BODY_BUILTINS,
  DECLARATION_BUILTINS,
  GLOBAL_BUILTINS,
  isElementaryTypeName,
  SOLIDITY_SPECIFIER,
  YUL_SPECIFIER,
} from "./builtins.js";
import { fail } from "./errors.js";
import { YUL_OPCODES } from "./print-yul.js";
import { boundTo, typeDeclaredBy } from "./scopes.js";
import type { BuiltinReference, ModuleBinding, ModuleLoader, SourceModule } from "./types.js";

/** What a module-level name stands for. A namespace is only ever the object of `namespace.name`. */
export type Linked<D> =
  | { readonly kind: "declaration"; readonly declaration: D }
  | BuiltinReference
  | { readonly kind: "namespace"; readonly module: SourceModule }
  | { readonly kind: "package"; readonly module: "solidity" | "yul" };

const NAMES =
  "A lens can name its own parameters and locals, and module-level imports, constants, structs, interfaces, immutables, libraries and internal(…) helpers";

const unread = (name: string): string =>
  `"${name}" is a module-level binding a lens cannot read: it is declared by destructuring, by a var inside a block, more than once, or as an enum or a namespace. ${NAMES}, each declared alone by a statement of the module's own level.`;

export interface Linker<D> {
  /** The value an expression names without being evaluated: a name, or `namespace.name`. */
  staticValue(m: SourceModule, node: AnyNode): Linked<D> | undefined;
  /**
   * What an expression in a body names: a name, or a path through namespaces such as `math.mulDivDown`,
   * which is one name. Undefined for a parameter or a local declared inside `within`, and for any other
   * expression.
   */
  nameOf(m: SourceModule, node: AnyNode, within: Span): Linked<D> | undefined;
  /**
   * What a name written as a type names: a name, or `namespace.name`. It is followed by the import or the
   * binding that declares it, as a value is, and never as a TypeScript type: undefined for a name a type
   * alias, an interface or a type parameter declares.
   */
  typeValue(m: SourceModule, name: AnyNode): Linked<D> | undefined;
}

export function linker<D>(
  loader: ModuleLoader,
  options: {
    /** The lens being linked, for errors. */
    readonly lens: string;
    /** Receives every file read. */
    readonly files: Set<string>;
    /** What a binding that is no import declares. */
    declarationOf(m: SourceModule, binding: Exclude<ModuleBinding, { kind: "import" }>): D;
  },
): Linker<D> {
  const { lens, files, declarationOf } = options;
  const error = (m: SourceModule, node: Span, message: string): never => fail(m, node, message, lens);

  /** The module `source` names when imported from `m`. `user` and `at` are where the name is used, for errors. */
  const target = (m: SourceModule, source: string, user: SourceModule, at: Span): SourceModule => {
    const file = loader.resolve(source, m.file);
    if (file === undefined) return error(user, at, `cannot resolve "${source}" from ${m.file}`);
    files.add(file);
    return loader.load(file);
  };

  const packageExport = (pkg: "solidity" | "yul", name: string, m: SourceModule, at: Span): Linked<D> => {
    if (name === "*") return { kind: "package", module: pkg };
    if (pkg === "yul") return { kind: "builtin", module: "yul", name };
    if (isElementaryTypeName(name) || DECLARATION_BUILTINS.has(name) || BODY_BUILTINS.has(name))
      return { kind: "builtin", module: "solidity", name };
    return error(m, at, `"${name}" is not something a lens can use from ${SOLIDITY_SPECIFIER}`);
  };

  /** What `m` gets by importing `imported` from `source`. `user` and `at` are where it is used, for errors. */
  const importedValue = (
    m: SourceModule,
    source: string,
    imported: string,
    user: SourceModule,
    at: Span,
  ): Linked<D> => {
    if (source === SOLIDITY_SPECIFIER) return packageExport("solidity", imported, user, at);
    if (source === YUL_SPECIFIER) return packageExport("yul", imported, user, at);
    const from = target(m, source, user, at);
    return imported === "*" ? { kind: "namespace", module: from } : exportedValue(from, imported, user, at);
  };

  /** The exports being followed, as `file\0name`: modules may export each other's names in a circle. */
  const exporting = new Set<string>();

  /**
   * True when `from` has an export named `name`: one it writes, or one an `export *` of it passes on.
   * Every export counts, whatever it exports, and none is followed to what it names. A module that is
   * already being asked for the name is where the search came from, and offers nothing more.
   */
  const offers = (from: SourceModule, name: string, user: SourceModule, at: Span, seen: Set<SourceModule>): boolean => {
    if (seen.has(from) || exporting.has(`${from.file}\0${name}`)) return false;
    seen.add(from);
    return from.exports.has(name) || from.starExports.some((source) => passesOn(from, source, name, user, at, seen));
  };

  /** True when the `export * from "source"` of `from` passes on a name `name`. */
  const passesOn = (
    from: SourceModule,
    source: string,
    name: string,
    user: SourceModule,
    at: Span,
    seen: Set<SourceModule>,
  ): boolean =>
    source === YUL_SPECIFIER ? YUL_OPCODES.has(name) : offers(target(from, source, user, at), name, user, at, seen);

  /**
   * What the `export *` declarations of `from` give as `name`: nothing for `default`, and otherwise what the
   * one declaration that offers the name gives. Two that offer it are refused, where they lead to one
   * binding too: which binding each leads to is not compared.
   */
  const starredValue = (from: SourceModule, name: string, user: SourceModule, at: Span): Linked<D> | undefined => {
    if (name === "default") return undefined;
    const [source, ...others] = from.starExports.filter((candidate) =>
      passesOn(from, candidate, name, user, at, new Set()),
    );
    if (source === undefined) return undefined;
    if (others.length)
      return error(
        user,
        at,
        `"${name}" is offered by more than one export * of ${from.file}: from "${[source, ...others].join('" and from "')}". The build does not work out whether they lead to one declaration. Export it by name there, as export { ${name} } from "…", or import it from the module that declares it`,
      );
    return importedValue(from, source, name, user, at);
  };

  /** The value `from` exports as `name`, or undefined when it exports no such name. */
  const exportedBy = (from: SourceModule, name: string, user: SourceModule, at: Span): Linked<D> | undefined => {
    const key = `${from.file}\0${name}`;
    if (exporting.has(key)) return error(user, at, `"${name}" is exported by ${from.file} in terms of itself`);
    exporting.add(key);
    try {
      const entry = from.exports.get(name);
      if (entry?.kind === "local") return valueOfName(from, entry.local, user, at);
      if (entry?.kind === "reexport") return importedValue(from, entry.source, entry.imported, user, at);
      if (entry?.kind === "default")
        return error(
          user,
          at,
          "a default export that is an expression cannot be used by a lens; export it under a name",
        );
      return starredValue(from, name, user, at);
    } finally {
      exporting.delete(key);
    }
  };

  /** The value `from` exports as `name`. `user` and `at` are where it is asked for, for errors. */
  const exportedValue = (from: SourceModule, name: string, user: SourceModule, at: Span): Linked<D> =>
    exportedBy(from, name, user, at) ??
    error(
      user,
      at,
      name === "default" && from.starExports.length > 0
        ? `"default" is not exported by ${from.file}: export * does not pass a default export on`
        : `"${name}" is not exported by ${from.file}`,
    );

  /**
   * The value of a name written in `m`, by what the scope analysis binds it to there. Undefined for a
   * parameter or a local declared inside `within`, and for an identifier that uses no value: a property
   * name, a key, or a name being declared.
   *
   * A binding of the code around a lens is a capture, which a lens compiled ahead of time cannot make. A
   * module-level binding the transform does not read is an error too, whatever it is named: only a name
   * that nothing in the module declares can be a global.
   */
  const valueOfIdentifier = (
    m: SourceModule,
    node: Span & { readonly name: string },
    within?: Span,
  ): Linked<D> | undefined => {
    const bound = boundTo(m, node);
    if (!bound) return undefined;
    const { name } = node;
    if (bound.kind === "global") {
      if (GLOBAL_BUILTINS.has(name)) return { kind: "builtin", module: "global", name };
      return error(m, node, `"${name}" is not a module-level name. ${NAMES}.`);
    }
    if (bound.kind === "local") {
      if (within && bound.scope.start >= within.start && bound.scope.end <= within.end) return undefined;
      return error(
        m,
        node,
        `"${name}" is a parameter or a local of the code around this lens, which a lens cannot capture. ${NAMES}.`,
      );
    }
    return bound.binding ? valueOfBinding(m, bound.binding) : error(m, node, unread(name));
  };

  /** The value of the module-level name `name` of `m`, which `m` exports. `user` and `at` are where it is used. */
  const valueOfName = (m: SourceModule, name: string, user: SourceModule, at: Span): Linked<D> => {
    const binding = m.bindings.get(name);
    return binding ? valueOfBinding(m, binding) : error(user, at, unread(name));
  };

  const valueOfBinding = (m: SourceModule, binding: ModuleBinding): Linked<D> =>
    binding.kind === "import"
      ? importedValue(m, binding.source, binding.imported, m, binding.node)
      : { kind: "declaration", declaration: declarationOf(m, binding) };

  /**
   * The value an expression names without being evaluated: a name, or `namespace.name`. Undefined for any
   * other expression.
   */
  const staticValue = (m: SourceModule, node: AnyNode): Linked<D> | undefined => {
    if (is(node, "Identifier")) return valueOfIdentifier(m, node);
    if (is(node, "MemberExpression") && !node.computed) {
      const object = unwrap(node.object);
      if (!is(object, "Identifier") && !is(object, "MemberExpression")) return undefined;
      const base = staticValue(m, object);
      if (base?.kind === "namespace") return exportedValue(base.module, node.property.name, m, node);
      if (base?.kind === "package") return packageExport(base.module, node.property.name, m, node);
    }
    return undefined;
  };

  const nameOf = (m: SourceModule, node: AnyNode, within: Span): Linked<D> | undefined => {
    if (is(node, "Identifier")) return valueOfIdentifier(m, node, within);
    if (!is(node, "MemberExpression") || node.computed) return undefined;
    let root = unwrap(node.object);
    while (is(root, "MemberExpression") && !root.computed) root = unwrap(root.object);
    const base = is(root, "Identifier") ? valueOfIdentifier(m, root, within) : undefined;
    return base?.kind === "namespace" || base?.kind === "package" ? staticValue(m, node) : undefined;
  };

  const typeValue = (m: SourceModule, name: AnyNode): Linked<D> | undefined => {
    if (is(name, "TSQualifiedName")) {
      const base = typeValue(m, name.left as unknown as AnyNode);
      if (base?.kind === "namespace") return exportedValue(base.module, name.right.name, m, name);
      if (base?.kind === "package") return packageExport(base.module, name.right.name, m, name);
      return undefined;
    }
    const declared = typeDeclaredBy(m, name);
    if (!declared) return undefined;
    return "binding" in declared
      ? valueOfBinding(m, declared.binding)
      : importedValue(m, declared.source, declared.imported, m, name);
  };

  return { staticValue, nameOf, typeValue };
}
