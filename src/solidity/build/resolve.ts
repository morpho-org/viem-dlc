/**
 * Resolve: every name a lens uses, to a module-level declaration.
 *
 * The transform parses modules and never runs them, so everything a lens uses must be readable from
 * source. A name in a body, a signature or a constant resolves to a module-level binding: a package
 * export, a struct, an interface, a helper, an immutable, a constant, a library, or an import of one of
 * those, followed through re-exports, `export *` and namespace imports with the host's resolver.
 * Anything else stops the build with the file, line and column.
 * Following a name is link.ts, which the lint rule uses too.
 *
 * What a name is bound to where it is written is read from the scope analysis of its module. A name
 * bound to a module-level binding the transform does not read is an error, and never a global.
 *
 * An `export *` is followed only where it is the one `export *` of its module that offers the name.
 * How a JavaScript engine links two that offer it is not worked out here: the import is refused.
 *
 * What a declaration is, is read from the syntax of its initializer and nothing else: no initializer is
 * evaluated, and no TypeScript type is read.
 */
import type { Span } from "oxc-parser";

import { type AnyNode, children, is, isThisParameter, keyName, unwrap, walk } from "./ast.js";
import { isElementaryTypeName } from "./builtins.js";
import { plainFunction } from "./call-target.js";
import { fail, failOnExtraArgument } from "./errors.js";
import { lensCall } from "./find.js";
import { type Linked, linker } from "./link.js";
import { refusedName } from "./names.js";
import type {
  ConstantDeclaration,
  FunctionBody,
  HelperDeclaration,
  ImmutableDeclaration,
  InterfaceDeclaration,
  LensSite,
  LibraryDeclaration,
  ModuleBinding,
  ModuleLoader,
  Reference,
  ResolvedDeclaration,
  ResolvedFunction,
  ResolvedLens,
  ResolvedSignature,
  SourceModule,
  StructDeclaration,
  TypeRef,
} from "./types.js";

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

type Value = Linked<ResolvedDeclaration>;

/** Gathers the declarations one function, signature or declaration names directly. */
type Uses = ResolvedDeclaration[];

/** The operators a constant a lens reads may use: where solc's literal arithmetic and `BigInt` agree. */
const CONSTANT_BINARY = new Set(["+", "-", "*", "**", "%", "<<", ">>", "&", "|", "^"]);
const CONSTANT_UNARY = new Set(["-", "~"]);

const notConstant = (what: string): string =>
  `${what} cannot be part of a constant a lens reads. Such a constant is built only from bigint literals, booleans, strings, other such constants, and the operators + - * ** % << >> & | ^ ~`;

export function resolve(site: LensSite, module: SourceModule, loader: ModuleLoader): ResolvedLens {
  const lens = site.name;
  const references = new Map<Span, Reference>();
  /** Keyed by the binding's own node, so a declaration reached twice is one declaration. */
  const declarations = new Map<Span, Mutable<ResolvedDeclaration>>();
  const busy = new Set<Span>();
  /** The lenses whose method is being read, by the const each initializes: one reached again calls itself. */
  const calling = new Set<Span>();
  /** The helpers that are the method of another lens, which this one calls. */
  const calledLenses = new Set<ResolvedDeclaration>();
  /** What the method of a lens written lens(…) names directly, and where it first names each. */
  const methodUses: Uses = [];
  const usedAt = new Map<ResolvedDeclaration, Span>();
  const moduleRank = new Map<SourceModule, number>();
  const files = new Set<string>([module.file]);

  const error = (m: SourceModule, node: Span, message: string): never => fail(m, node, message, lens);

  /** Stops the build when a name cannot be printed as a Solidity name. A field or an interface function is a `member`. */
  const named = (m: SourceModule, at: Span, name: string, member = false): void => {
    const refused = refusedName(name, member ? "member" : "scoped");
    if (refused) error(m, at, refused);
  };

  const takes = (m: SourceModule, call: { readonly arguments: readonly Span[] }, most: number, what: string): void =>
    failOnExtraArgument(m, call, most, what, lens);

  // ---- names ------------------------------------------------------------------------------------------
  const { staticValue, nameOf, typeValue } = linker<ResolvedDeclaration>(loader, {
    lens,
    files,
    declarationOf: (m, binding) => declarationOf(m, binding),
  });

  const asReference = (value: Value, m: SourceModule, node: Span): Reference =>
    value.kind === "namespace" || value.kind === "package"
      ? error(m, node, "a namespace import can only be used as namespace.name")
      : value;

  const use = (uses: Uses, reference: Reference, node: Span): Reference => {
    references.set(node, reference);
    if (reference.kind === "declaration" && !uses.includes(reference.declaration)) {
      uses.push(reference.declaration);
      if (uses === methodUses) usedAt.set(reference.declaration, node);
    }
    return reference;
  };

  const isBuiltin = (value: Value | undefined, name: string): boolean =>
    value?.kind === "builtin" && value.module === "solidity" && value.name === name;

  // ---- types and signatures ----------------------------------------------------------------------------
  const typeRef = (m: SourceModule, raw: Span, uses: Uses): TypeRef => {
    const node = unwrap(raw);
    if (is(node, "ArrayExpression")) {
      const [element] = node.elements;
      if (node.elements.length !== 1 || !element || is(element, "SpreadElement"))
        return error(m, node, "an array type is written [T], with one element type");
      return { kind: "array", element: typeRef(m, element, uses) };
    }
    const value = staticValue(m, node);
    if (value) {
      const reference = asReference(value, m, node);
      if (reference.kind === "builtin" && reference.module === "solidity" && isElementaryTypeName(reference.name)) {
        use(uses, reference, node);
        return { kind: "elementary", name: reference.name };
      }
      if (reference.kind === "declaration") {
        const { declaration } = reference;
        if (declaration.kind === "struct" || declaration.kind === "interface") {
          use(uses, reference, node);
          return declaration.kind === "struct" ? { kind: "struct", declaration } : { kind: "interface", declaration };
        }
      }
    }
    return error(m, node, "this is not a type. A type is an elementary type, a struct class, an interface, or [T]");
  };

  const signature = (m: SourceModule, raw: Span, uses: Uses): ResolvedSignature => {
    const node = unwrap(raw);
    const malformed = (): never =>
      error(m, node, "a signature is written view(…) or pure(…), optionally followed by .returns(…)");
    if (!is(node, "CallExpression")) return malformed();
    const callee = unwrap(node.callee);
    let base = node;
    let outputNodes: readonly Span[] = [];
    if (is(callee, "MemberExpression") && !callee.computed && callee.property.name === "returns") {
      const inner = unwrap(callee.object);
      if (!is(inner, "CallExpression")) return malformed();
      base = inner;
      outputNodes = node.arguments;
    }
    const builder = staticValue(m, unwrap(base.callee));
    const mutability = isBuiltin(builder, "view") ? "view" : isBuiltin(builder, "pure") ? "pure" : malformed();
    return {
      mutability,
      inputs: base.arguments.map((argument) => typeRef(m, argument, uses)),
      outputs: outputNodes.map((argument) => typeRef(m, argument, uses)),
      origin: { module: m, node },
    };
  };

  // ---- the signature a method is written with ------------------------------------------------------------
  const ANNOTATED =
    "A parameter and the return value of a lens method are each annotated with an elementary type of the package, such as uint256, a struct class, or array<T> for an array of T, several return values with a tuple of them, such as [uint256, bool], and none with void";

  /**
   * The type an annotation names. It is read as a name and never as a TypeScript type: no alias is
   * followed, and a type with no Solidity name, such as bigint, is refused where it is written.
   */
  const annotatedType = (m: SourceModule, annotation: AnyNode, uses: Uses): TypeRef => {
    if (is(annotation, "TSBooleanKeyword")) return { kind: "elementary", name: "bool" };
    if (is(annotation, "TSStringKeyword")) return { kind: "elementary", name: "string" };
    if (is(annotation, "TSBigIntKeyword") || is(annotation, "TSNumberKeyword"))
      return error(
        m,
        annotation,
        `${m.code.slice(annotation.start, annotation.end)} has no width, so it names no Solidity type. Name the type, such as uint256. ${ANNOTATED}`,
      );
    if (is(annotation, "TSArrayType"))
      return error(
        m,
        annotation,
        `${m.code.slice(annotation.start, annotation.end)} is a JavaScript array, which a lens has none of: an array of T is annotated array<T>, the type array(T, n) makes. ${ANNOTATED}`,
      );
    const value = is(annotation, "TSTypeReference")
      ? typeValue(m, annotation.typeName as unknown as AnyNode)
      : undefined;
    const typeArguments = (annotation.typeArguments as AnyNode | null)?.params as AnyNode[] | undefined;
    if (value?.kind === "builtin" && value.module === "solidity" && value.name === "array") {
      const [element, ...rest] = typeArguments ?? [];
      if (!element || rest.length)
        return error(m, annotation, `an array is annotated array<T>, with one element type. ${ANNOTATED}`);
      use(uses, value, annotation);
      return { kind: "array", element: annotatedType(m, element, uses) };
    }
    if (typeArguments)
      return error(m, annotation, `this annotation names no type a lens method can declare. ${ANNOTATED}`);
    if (value?.kind === "builtin" && value.module === "solidity" && isElementaryTypeName(value.name)) {
      use(uses, value, annotation);
      return { kind: "elementary", name: value.name };
    }
    if (value?.kind === "declaration" && value.declaration.kind === "struct") {
      use(uses, value, annotation);
      return { kind: "struct", declaration: value.declaration };
    }
    return error(m, annotation, `this annotation names no type a lens method can declare. ${ANNOTATED}`);
  };

  /**
   * The function a lens written `lens({ … })` is: its signature is the method's, as it is written. It is
   * the entry point of its own lens, and a helper of a lens that calls it.
   */
  const methodEntry = (m: SourceModule, method: LensSite["method"], dependencies: Uses): ResolvedFunction => {
    const { name, key } = method;
    const fn = method.function as unknown as AnyNode;
    named(m, key, name);
    if (fn.typeParameters) error(m, fn.typeParameters as Span, "the method of a lens takes no type parameter");
    const inputs = (fn.params as AnyNode[]).map((parameter) => {
      if (parameter.type !== "Identifier" || isThisParameter(parameter))
        return error(m, parameter, "a parameter of a lens method is a plain name with its type, as in x: uint256");
      if (parameter.optional) return error(m, parameter, `the parameter "${parameter.name}" cannot be optional`);
      const annotation = (parameter.typeAnnotation as AnyNode | null)?.typeAnnotation;
      if (!annotation)
        return error(
          m,
          parameter,
          `the parameter "${parameter.name}" has no type annotation. The entry point's signature is read from the method as it is written, before a compiler erases its types. ${ANNOTATED}`,
        );
      return annotatedType(m, annotation as unknown as AnyNode, dependencies);
    });
    const returned = (fn.returnType as AnyNode | null)?.typeAnnotation as AnyNode | undefined;
    if (!returned)
      error(
        m,
        key,
        `the method "${name}" has no return type annotation. The entry point's signature is read from the method as it is written, before a compiler erases its types. ${ANNOTATED}`,
      );
    const tuple = is(returned, "TSTupleType") ? (returned.elementTypes as AnyNode[]) : undefined;
    if (tuple && tuple.length < 2)
      error(
        m,
        returned as AnyNode,
        "several return values are annotated as a tuple of two or more, such as [uint256, bool]; one value is annotated without the brackets",
      );
    const outputs = is(returned, "TSVoidKeyword")
      ? []
      : (tuple ?? [returned as AnyNode]).map((type) => annotatedType(m, type, dependencies));
    walk(fn, (node) => {
      if (is(node, "ThisExpression"))
        error(
          m,
          node,
          "the method of a lens cannot use this: a lens calls another by its name, and a try around that call makes it external",
        );
    });
    const body = method.function;
    scanFunction(m, body, dependencies);
    return {
      name,
      signature: { mutability: "view", inputs, outputs, origin: { module: m, node: body } },
      body,
      module: m,
      dependencies,
    };
  };

  // ---- bodies ----------------------------------------------------------------------------------------------
  const functionLiteral = (m: SourceModule, raw: Span | undefined, at: Span, what: string): FunctionBody => {
    const node = raw && unwrap(raw);
    if (!is(node, "ArrowFunctionExpression") && !is(node, "FunctionExpression"))
      return error(m, node ?? at, `${what} must be a function written in place`);
    if (node.async || node.generator) return error(m, node, "a lens function cannot be async or a generator");
    return node;
  };

  /**
   * Records what every name under `node` resolves to, unless the function `fn` that holds it declares the
   * name itself. Which is which is read from the scope analysis; a property name and a key use no name.
   */
  const scan = (m: SourceModule, node: AnyNode, fn: Span, uses: Uses): void => {
    const value = nameOf(m, node, fn);
    if (value) use(uses, asReference(value, m, node), node);
    if (value || is(node, "Identifier")) return;
    for (const child of children(node)) scan(m, child, fn, uses);
  };

  const scanFunction = (m: SourceModule, fn: FunctionBody, uses: Uses): void =>
    scan(m, fn as unknown as AnyNode, fn, uses);

  /** The functions of a library: each declared signature with its implementation. */
  const functionsOf = (
    m: SourceModule,
    signatures: AnyNode,
    implementation: AnyNode,
    owner: string,
  ): ResolvedFunction[] => {
    const bodies = new Map<string, AnyNode>();
    for (const property of implementation.properties as AnyNode[]) {
      const name = is(property, "Property") && !property.computed ? keyName(property.key) : undefined;
      if (name === undefined || !is(property, "Property") || property.kind !== "init")
        return error(m, property, `the implementation of ${owner} can only have plain functions under plain keys`);
      if (bodies.has(name))
        return error(m, property.key, `"${name}" is written twice in the implementation of ${owner}`);
      bodies.set(name, property);
    }
    const functions: ResolvedFunction[] = [];
    const declared = new Set<string>();
    for (const property of signatures.properties as AnyNode[]) {
      const name = is(property, "Property") && !property.computed ? keyName(property.key) : undefined;
      if (name === undefined || !is(property, "Property") || property.kind !== "init" || property.method)
        return error(m, property, `the declaration of ${owner} can only have signatures under plain keys`);
      if (declared.has(name))
        return error(m, property.key, `"${name}" is written twice in the declaration of ${owner}`);
      declared.add(name);
      named(m, property.key, name);
      const implemented = bodies.get(name);
      if (!implemented) return error(m, property, `${owner} declares "${name}" and does not implement it`);
      bodies.delete(name);
      const dependencies: Uses = [];
      const resolved = signature(m, property.value, dependencies);
      const body = functionLiteral(m, implemented.value as Span, implemented, `the implementation of "${name}"`);
      scanFunction(m, body, dependencies);
      functions.push({ name, signature: resolved, body, module: m, dependencies });
    }
    for (const [name, property] of bodies)
      return error(m, property, `${owner} implements "${name}" and does not declare its signature`);
    return functions;
  };

  // ---- declarations --------------------------------------------------------------------------------------------
  /**
   * The entries of an object literal. With `members`, each key is printed as a Solidity name, and must be one.
   * A key is written once: JavaScript would keep the last of two, without a word.
   */
  const plainEntries = (
    m: SourceModule,
    raw: Span | undefined,
    at: Span,
    what: string,
    members = false,
  ): [string, AnyNode][] => {
    const node = raw && unwrap(raw);
    if (!is(node, "ObjectExpression"))
      return error(m, node ?? at, `${what} must be an object literal written in place`);
    const written = new Set<string>();
    return node.properties.map((property): [string, AnyNode] => {
      const name = is(property, "Property") && !property.computed ? keyName(property.key) : undefined;
      if (name === undefined || !is(property, "Property") || property.kind !== "init" || property.method)
        return error(m, property, `${what} can only have plain keys`);
      if (written.has(name)) return error(m, property.key, `"${name}" is written twice in ${what}`);
      written.add(name);
      if (members) named(m, property.key, name, true);
      return [name, property.value as unknown as AnyNode];
    });
  };

  const register = <D extends Mutable<ResolvedDeclaration>>(m: SourceModule, key: Span, declaration: D): D => {
    if (!moduleRank.has(m)) moduleRank.set(m, moduleRank.size);
    declarations.set(key, declaration);
    return declaration;
  };

  const constantExpression = (m: SourceModule, raw: Span, uses: Uses): void => {
    const node = unwrap(raw);
    function refused(what: string): never {
      return error(m, node, notConstant(what));
    }
    if (is(node, "Literal")) {
      // JavaScript and a lens both read the constant, so it holds only what means the same to both.
      if (typeof node.value === "number")
        error(
          m,
          node,
          "a Number literal cannot be part of a constant a lens reads: JavaScript computes with Numbers as floats, and in 32 bits where it shifts, and solc computes exactly, so the constant would mean two different values. Write it as a bigint, with the n suffix",
        );
      if (typeof node.value === "string" && node.value.startsWith("0x"))
        error(
          m,
          node,
          "a string that starts with 0x cannot be a constant a lens reads: a body can read it as a hex literal or an address, and JavaScript reads it as text, so the constant would mean two different values. Write the literal in the body",
        );
      if (!["bigint", "boolean", "string"].includes(typeof node.value)) refused("this literal");
      return;
    }
    if (is(node, "Identifier") || is(node, "MemberExpression")) {
      const value = staticValue(m, node);
      if (value?.kind !== "declaration" || value.declaration.kind !== "constant") refused("this name");
      use(uses, value, node);
      return;
    }
    if (is(node, "UnaryExpression")) {
      if (!CONSTANT_UNARY.has(node.operator)) refused(`the operator ${node.operator}`);
      constantExpression(m, node.argument, uses);
      return;
    }
    if (is(node, "BinaryExpression")) {
      if (node.operator === "/") {
        // The operator is the one slash between the operands that is not in a comment.
        const between = m.code.slice(node.left.end, node.right.start);
        const comments = /\/\*[\s\S]*?\*\/|\/\/.*/g;
        const at = node.left.end + between.replace(comments, (comment) => " ".repeat(comment.length)).indexOf("/");
        error(
          m,
          { start: at, end: at + 1 },
          "a constant a lens reads cannot use /: solc divides literals exactly and JavaScript's BigInt truncates, so the constant would mean two different values. Divide inside the body, where the division is Solidity's",
        );
      }
      if (!CONSTANT_BINARY.has(node.operator)) refused(`the operator ${node.operator}`);
      constantExpression(m, node.left, uses);
      constantExpression(m, node.right, uses);
      return;
    }
    if (is(node, "CallExpression"))
      refused("a call (a hash or any other computed value is written inside a body, where solc computes it)");
    refused("this expression");
  };

  const declarationOf = (m: SourceModule, binding: Exclude<ModuleBinding, { kind: "import" }>): ResolvedDeclaration => {
    const key = binding.node;
    const known = declarations.get(key);
    if (known) return known;
    if (busy.has(key)) return error(m, key, `"${binding.name}" is defined in terms of itself`);
    const base = { name: binding.name, module: m, dependencies: [] as Uses };

    const plain = plainFunction(binding);
    if (plain === "declaration")
      return error(m, key, `"${binding.name}" is a plain function; wrap it in internal(…) to call it from a lens`);

    if (binding.kind === "class") {
      const superClass = binding.node.superClass && unwrap(binding.node.superClass);
      if (!is(superClass, "CallExpression") || !isBuiltin(staticValue(m, unwrap(superClass.callee)), "Struct"))
        return error(m, key, `class "${binding.name}" does not extend Struct({ … })`);
      takes(m, superClass, 1, "Struct(…)");
      // The rewrite removes the class with the lens once nothing else reads it, and a decorator is code
      // that runs where the class is declared.
      const [decorator] = binding.node.decorators;
      if (decorator)
        return error(
          m,
          decorator,
          "a struct class has no decorator: the class goes from the module with the lens, and what the decorator does would go with it",
        );
      // A member that is only a type is erased by a compiler, and is no member.
      const members = binding.node.body.body.filter(
        (member) => !is(member, "TSIndexSignature") && !(is(member, "PropertyDefinition") && member.declare),
      );
      if (members.length) return error(m, binding.node.body, "a struct class has no members");
      named(m, binding.node.id ?? key, binding.name);
      const struct = register<Mutable<StructDeclaration>>(m, key, { ...base, kind: "struct", node: key, fields: [] });
      struct.fields = plainEntries(m, superClass.arguments[0], superClass, "the fields of a struct", true).map(
        ([name, node]) => ({ name, type: typeRef(m, node, struct.dependencies as Uses), origin: { module: m, node } }),
      );
      return struct;
    }

    // What is left is no function declaration and no class: a variable.
    const variable = binding as Extract<ModuleBinding, { kind: "variable" }>;
    if (variable.declarationKind !== "const")
      return error(
        m,
        key,
        `"${binding.name}" is declared with ${variable.declarationKind}; a lens can only read a module-level const`,
      );
    if (!variable.init) return error(m, key, `"${binding.name}" has no initializer`);
    const init = unwrap(variable.init);

    if (is(init, "CallExpression")) {
      const callee = unwrap(init.callee);
      const called = staticValue(m, callee);
      if (isBuiltin(called, "internal") || isBuiltin(called, "iface") || isBuiltin(called, "immutable"))
        named(m, variable.node.id, binding.name);
      if (isBuiltin(called, "lens")) {
        // The lens another one calls is a helper of the caller: its method, under the method's own name.
        if (calling.has(key))
          return error(
            m,
            key,
            `the lens "${binding.name}" is called from its own method, directly or through another lens. A lens does not call itself`,
          );
        const { method } = lensCall(m, init, binding.name);
        calling.add(key);
        const dependencies: Uses = [];
        const entry = methodEntry(m, method, dependencies);
        calling.delete(key);
        const child = register<Mutable<HelperDeclaration>>(m, key, {
          ...base,
          ...entry,
          kind: "helper",
          node: method.function,
          lens: true,
        });
        calledLenses.add(child);
        return child;
      }
      if (isBuiltin(called, "internal")) {
        takes(m, init, 2, "internal(…)");
        const helper = register<Mutable<HelperDeclaration>>(m, key, {
          ...base,
          kind: "helper",
          node: init,
          lens: false,
          signature: undefined as never,
          body: undefined as never,
        });
        helper.signature = signature(m, init.arguments[0] ?? init, helper.dependencies as Uses);
        helper.body = functionLiteral(m, init.arguments[1], init, "the second argument of internal(…)");
        scanFunction(m, helper.body, helper.dependencies as Uses);
        return helper;
      }
      if (isBuiltin(called, "iface")) {
        takes(m, init, 1, "iface(…)");
        const declared = register<Mutable<InterfaceDeclaration>>(m, key, {
          ...base,
          kind: "interface",
          node: init,
          functions: [],
        });
        declared.functions = plainEntries(m, init.arguments[0], init, "the functions of an interface", true).map(
          ([name, node]) => ({ name, signature: signature(m, node, declared.dependencies as Uses) }),
        );
        return declared;
      }
      if (isBuiltin(called, "immutable")) {
        takes(m, init, 1, "immutable(…)");
        const declared = register<Mutable<ImmutableDeclaration>>(m, key, {
          ...base,
          kind: "immutable",
          node: init,
          type: undefined as never,
        });
        declared.type = typeRef(m, init.arguments[0] ?? init, declared.dependencies as Uses);
        return declared;
      }
      if (is(callee, "MemberExpression") && !callee.computed && callee.property.name === "implementation") {
        const inner = unwrap(callee.object);
        const made = is(inner, "CallExpression") ? staticValue(m, unwrap(inner.callee)) : undefined;
        if (is(inner, "CallExpression") && isBuiltin(made, "library")) {
          const [nameNode, signatures] = inner.arguments.map(unwrap);
          const implementation = init.arguments[0] && unwrap(init.arguments[0]);
          if (!is(nameNode, "Literal") || typeof nameNode.value !== "string")
            return error(m, nameNode ?? inner, "the first argument of library(…) must be a string literal: its name");
          if (!is(signatures, "ObjectExpression") || !is(implementation, "ObjectExpression"))
            return error(m, init, "library(name, { … }).implementation({ … }) takes object literals written in place");
          takes(m, inner, 2, "library(…)");
          takes(m, init, 1, ".implementation(…)");
          named(m, nameNode, nameNode.value);
          const declared = register<Mutable<LibraryDeclaration>>(m, key, {
            ...base,
            name: nameNode.value,
            kind: "library",
            node: init,
            functions: [],
          });
          declared.functions = functionsOf(m, signatures, implementation, `library ${nameNode.value}`);
          for (const fn of declared.functions)
            for (const used of fn.dependencies)
              if (!declared.dependencies.includes(used)) (declared.dependencies as Uses).push(used);
          return declared;
        }
      }
    }

    if (plain === "expression") return error(m, init, notConstant("this expression"));
    busy.add(key);
    try {
      const dependencies: Uses = [];
      constantExpression(m, variable.init, dependencies);
      return register<Mutable<ConstantDeclaration>>(m, key, {
        ...base,
        kind: "constant",
        node: variable.init,
        dependencies,
        expression: variable.init,
      });
    } finally {
      busy.delete(key);
    }
  };

  // ---- the lens ------------------------------------------------------------------------------------------------------
  for (const binding of module.bindings.values())
    if (binding.kind === "variable" && binding.init && (unwrap(binding.init) as Span) === site.node)
      calling.add(binding.node);
  const entry = methodEntry(module, site.method, methodUses);

  const immutables: { key: string; declaration: ImmutableDeclaration; node: Span }[] = [];
  /** Each key of the captures is a name `with({ … })` takes. */
  if (site.captures)
    for (const [key, node] of plainEntries(module, site.captures, site.captures, "the captures of a lens")) {
      const named = staticValue(module, unwrap(node));
      if (named?.kind !== "declaration" || named.declaration.kind !== "immutable")
        return error(module, node, `"${key}" must name a module-level immutable(…)`);
      if (immutables.some((listed) => listed.declaration === named.declaration))
        return error(module, node, `"${key}" lists an immutable the lens already captures`);
      references.set(unwrap(node), named);
      immutables.push({ key, declaration: named.declaration, node });
    }

  // A lens captures exactly the immutables it uses, the ones of the lenses it calls included.
  const CAPTURE = "A lens lists the immutables it uses before its method, as lens({ vault }, { … })";
  const listed = new Set<ResolvedDeclaration>(immutables.map((immutable) => immutable.declaration));
  const reached = new Set<ResolvedDeclaration>();
  /** The first immutable `declaration` is or reaches that the lens does not list. */
  const unlisted = (declaration: ResolvedDeclaration): ResolvedDeclaration | undefined => {
    if (reached.has(declaration)) return undefined;
    reached.add(declaration);
    if (declaration.kind === "immutable") return listed.has(declaration) ? undefined : declaration;
    for (const dependency of declaration.dependencies) {
      const found = unlisted(dependency);
      if (found) return found;
    }
    return undefined;
  };
  for (const dependency of methodUses) {
    const found = unlisted(dependency);
    if (!found) continue;
    const at = usedAt.get(dependency) as Span;
    const written = module.code.slice(at.start, at.end);
    error(
      module,
      at,
      found === dependency
        ? `"${written}" is an immutable this lens does not capture. ${CAPTURE}`
        : calledLenses.has(dependency)
          ? `the lens "${written}" captures the immutable "${found.name}", which this lens does not capture. A lens that is called runs inside its caller, and reads the caller's immutables. ${CAPTURE}`
          : `"${written}" uses the immutable "${found.name}", which this lens does not capture. ${CAPTURE}`,
    );
  }
  for (const { key, declaration, node } of immutables)
    if (!reached.has(declaration))
      error(
        module,
        node,
        `"${key}" is captured, and nothing the lens runs uses it. A capture is a constructor argument: remove it`,
      );

  // Other modules first, in the order they were first reached; then the lens's own. Source order within each.
  /* v8 ignore next -- @preserve: a module was ranked when its first declaration was reached, and the fallback after ?? is there for the type checker */
  const rank = (m: SourceModule) => (m === module ? Number.POSITIVE_INFINITY : (moduleRank.get(m) ?? 0));
  const ordered = [...declarations.values()].sort(
    (a, b) =>
      (rank(a.module) === rank(b.module) ? 0 : rank(a.module) < rank(b.module) ? -1 : 1) || a.node.start - b.node.start,
  );
  // A name is printed as it is written and is never changed, so no two declarations share one, and none
  // shares the contract's or the entry point's. A library's functions are in scope of everything the
  // library's bodies name, so a declaration shares no name with one of them either. The second is refused.
  const taken = new Map([
    [lens, `contract ${lens}`],
    [entry.name, "the entry point"],
  ]);
  const declared = new Map<string, string>();
  const inLibraries = new Map<string, string>();
  const shared = (m: SourceModule, at: Span, name: string, other: string | undefined): void => {
    if (other !== undefined)
      error(
        m,
        at,
        `"${name}" is also the name of ${other}. A name is printed in Solidity as it is written and is never changed, so two declarations of a lens cannot share one: rename one of them`,
      );
  };
  for (const declaration of ordered) {
    if (declaration.kind === "constant") continue;
    const { name, kind } = declaration;
    shared(declaration.module, declaration.node, name, taken.get(name) ?? declared.get(name) ?? inLibraries.get(name));
    declared.set(name, kind === "interface" || kind === "immutable" ? `an ${kind}` : `a ${kind}`);
    if (kind !== "library") continue;
    for (const fn of declaration.functions) {
      // A function of a library is reached as Library.f, so it shares a name with the entry point freely.
      shared(fn.module, fn.body, fn.name, declared.get(fn.name));
      inLibraries.set(fn.name, `a function of library ${name}`);
    }
  }

  return {
    site,
    module,
    name: lens,
    entry,
    immutables: immutables.map(({ key, declaration }) => ({ key, declaration })),
    declarations: ordered,
    references,
    files: [...files],
  };
}
