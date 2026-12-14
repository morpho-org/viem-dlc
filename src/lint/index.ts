/**
 * Lint rules for modules that define lenses, as a plain ESLint-API plugin with no runtime imports: it loads
 * in ESLint's flat config and in oxlint's `jsPlugins`.
 */
import { type EstreeNode, lensBindings, lensFactories, localExports, unwrap } from "../internal/lens-roots.js";

type Variable = { name: string; defs: readonly { type: string; node?: EstreeNode }[] };
type Scope = { upper: Scope | null; set?: ReadonlyMap<string, Variable>; variables: readonly Variable[] };

/** The part of a rule's context these rules use. */
export type RuleContext = {
  options: readonly unknown[];
  sourceCode: { getScope(node: EstreeNode): Scope };
  report(descriptor: { node: EstreeNode; messageId: string; data?: Record<string, string> }): void;
};

/** A rule as ESLint and oxlint take it. */
export type Rule = {
  meta: {
    type: "problem";
    docs: { description: string; url: string };
    messages: Record<string, string>;
    schema: readonly object[];
  };
  create(context: RuleContext): Record<string, (node: EstreeNode) => void>;
};

const DOCS = "https://github.com/morpho-org/viem-dlc#lint";
const ARRAY_MUTATORS = new Set(["push", "pop", "shift", "unshift", "splice", "sort", "reverse", "fill", "copyWithin"]);
const OBJECT_MUTATORS = new Set(["assign", "defineProperty", "defineProperties", "setPrototypeOf"]);
const DEFAULT_ALLOW = ["server-only", "client-only"];

/** The variable `name` means where `node` is, if any scope declares it. */
function resolve(context: RuleContext, node: EstreeNode, name: string): Variable | undefined {
  for (let scope: Scope | null = context.sourceCode.getScope(node); scope; scope = scope.upper) {
    const variable = scope.set?.get(name) ?? scope.variables.find((candidate) => candidate.name === name);
    if (variable) return variable;
  }
  return undefined;
}

/** The identifier a member chain starts at: `abi` in `abi[0].inputs`, through casts and optional chains. */
function chainRoot(node: EstreeNode): EstreeNode | undefined {
  const inner = unwrap(node.type === "ChainExpression" ? (node.expression as EstreeNode) : node);
  if (inner.type === "Identifier") return inner;
  if (inner.type === "MemberExpression") return chainRoot(inner.object as EstreeNode);
  return undefined;
}

/** A member's name, written `.name` or `["name"]`. */
const memberName = (member: EstreeNode) => {
  const property = member.property as EstreeNode;
  if (!member.computed) return property.name as string | undefined;
  return property.type === "Literal" && typeof property.value === "string" ? property.value : undefined;
};

/** The member expressions an assignment target writes, through destructuring. */
function writtenMembers(target: EstreeNode | null | undefined, members: EstreeNode[] = []): EstreeNode[] {
  if (!target) return members;
  const inner = unwrap(target);
  switch (inner.type) {
    case "MemberExpression":
      members.push(inner);
      break;
    case "ArrayPattern":
      for (const element of inner.elements as (EstreeNode | null)[]) writtenMembers(element, members);
      break;
    case "ObjectPattern":
      for (const property of inner.properties as EstreeNode[])
        writtenMembers((property.type === "RestElement" ? property.argument : property.value) as EstreeNode, members);
      break;
    case "RestElement":
      writtenMembers(inner.argument as EstreeNode, members);
      break;
    case "AssignmentPattern":
      writtenMembers(inner.left as EstreeNode, members);
      break;
  }
  return members;
}

const noMutatingImports: Rule = {
  meta: {
    type: "problem",
    docs: { description: "Disallow mutating the value of an imported binding.", url: DOCS },
    messages: {
      mutated:
        "{{name}} is imported, so this changes it for every module that imports it, but only once this module has run. A lens build evaluates a lens's imports without this module, so a lens that reads {{name}} would differ between the build and runtime. Change it where it is declared instead.",
    },
    schema: [],
  },
  create(context) {
    const check = (node: EstreeNode, target: EstreeNode) => {
      const root = chainRoot(target);
      if (!root) return;
      const name = root.name as string;
      if (resolve(context, root, name)?.defs.some((def) => def.type === "ImportBinding"))
        context.report({ node, messageId: "mutated", data: { name } });
    };
    const checkMembers = (node: EstreeNode, target: EstreeNode) => {
      for (const member of writtenMembers(target)) check(node, member);
    };
    return {
      AssignmentExpression: (node) => checkMembers(node, node.left as EstreeNode),
      ForInStatement: (node) => checkMembers(node, node.left as EstreeNode),
      ForOfStatement: (node) => checkMembers(node, node.left as EstreeNode),
      UpdateExpression: (node) => checkMembers(node, node.argument as EstreeNode),
      UnaryExpression: (node) => {
        if (node.operator === "delete") checkMembers(node, node.argument as EstreeNode);
      },
      CallExpression: (node) => {
        const callee = unwrap(node.callee as EstreeNode);
        if (callee.type !== "MemberExpression") return;
        const method = memberName(callee);
        if (method === undefined) return;
        const object = unwrap(callee.object as EstreeNode);
        // A namespace's own member is an export, such as a library's `sort`, not an array method.
        const namespace =
          object.type === "Identifier" &&
          resolve(context, object, object.name as string)?.defs.some(
            (def) => def.node?.type === "ImportNamespaceSpecifier",
          );
        if (ARRAY_MUTATORS.has(method) && !namespace) check(node, callee.object as EstreeNode);
        const [first] = node.arguments as EstreeNode[];
        if (
          OBJECT_MUTATORS.has(method) &&
          first &&
          object.type === "Identifier" &&
          object.name === "Object" &&
          !resolve(context, object, "Object")?.defs.length
        )
          check(node, first);
      },
    };
  },
};

const noSideEffectImportsWithLenses: Rule = {
  meta: {
    type: "problem",
    docs: { description: "Disallow bare imports in a module that exports a lens.", url: DOCS },
    messages: {
      bare: "The lens build drops bare imports such as '{{source}}' when it evaluates {{lens}}, so the lens must not depend on what this import does. Move it into a module without lenses.",
    },
    schema: [
      {
        type: "object",
        properties: { allow: { type: "array", items: { type: "string" } } },
        additionalProperties: false,
      },
    ],
  },
  create(context) {
    const allow = new Set((context.options[0] as { allow?: readonly string[] } | undefined)?.allow ?? DEFAULT_ALLOW);
    return {
      Program: (program) => {
        const body = program.body as EstreeNode[];
        const factories = lensFactories(body);
        if (factories.size === 0) return;
        const bindings = lensBindings(body, factories);
        const lens = [...localExports(body)].find(([, { local }]) => {
          const kind = bindings.get(local)?.kind;
          return kind === "view" || kind === "renamed";
        })?.[0];
        if (lens === undefined) return;
        for (const statement of body) {
          if (statement.type !== "ImportDeclaration" || statement.importKind === "type") continue;
          if ((statement.specifiers as EstreeNode[]).length > 0) continue;
          const source = (statement.source as EstreeNode).value as string;
          if (!allow.has(source)) context.report({ node: statement, messageId: "bare", data: { source, lens } });
        }
      },
    };
  },
};

const rules = {
  "no-mutating-imports": noMutatingImports,
  "no-side-effect-imports-with-lenses": noSideEffectImportsWithLenses,
};

/** The plugin: `viem-dlc/<rule>` in ESLint and oxlint, and a flat config enabling both rules. */
const plugin: {
  meta: { name: string; version: string };
  rules: typeof rules;
  configs: { recommended: { plugins: Record<string, unknown>; rules: Record<string, "error"> } };
} = {
  meta: { name: "viem-dlc", version: "0.0.22" },
  rules,
  configs: {
    recommended: {
      plugins: {},
      rules: {
        "viem-dlc/no-mutating-imports": "error",
        "viem-dlc/no-side-effect-imports-with-lenses": "error",
      },
    },
  },
};
plugin.configs.recommended.plugins["viem-dlc"] = plugin;

export default plugin;
