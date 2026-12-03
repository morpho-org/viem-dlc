/**
 * Lint: the calls a lens body makes to plain JavaScript functions, found where they are written.
 *
 * The build refuses such a call where the function is declared, and stops at the first. This reads the
 * same modules the same way and gives every call, at the call: the lenses are the ones find gives, a
 * callee is followed to its binding by the linker the resolver uses, and whether that binding is a plain
 * function is the judgement the resolver makes. Nothing is evaluated, and no module is run.
 *
 * A callee the linker refuses is a call the build stops at too, so it is given as well, with the build's
 * own reason. A module the build cannot parse, or a lens it cannot find the shape of, gives nothing here:
 * the build reports that.
 */
import type { Span } from "oxc-parser";

import { type AnyNode, is, unwrap, walk } from "./ast.js";
import { plainFunction } from "./call-target.js";
import { LensError } from "./errors.js";
import { find } from "./find.js";
import { linker } from "./link.js";
import type { ModuleBinding, ModuleLoader, SourceModule } from "./types.js";

/** One call a lens body makes that the build refuses. */
export interface RefusedCall {
  /** The call expression. */
  readonly node: Span;
  /** The lens whose body holds the call. */
  readonly lens: string;
  /** The callee, as written. */
  readonly callee: string;
  /** `plain`: the callee is a plain JavaScript function. `unresolved`: the build cannot tell what it is. */
  readonly kind: "plain" | "unresolved";
  readonly message: string;
}

export function refusedCalls(module: SourceModule, loader: ModuleLoader): RefusedCall[] {
  const calls: RefusedCall[] = [];
  let sites: ReturnType<typeof find>;
  try {
    sites = find(module);
  } catch (cause) {
    /* v8 ignore next -- @preserve: find raises nothing else, and what it does not raise is not this module's to hide */
    if (!(cause instanceof LensError)) throw cause;
    return calls;
  }
  for (const site of sites) {
    const { nameOf } = linker<ModuleBinding>(loader, {
      lens: site.name,
      files: new Set(),
      declarationOf: (_, binding) => binding,
    });
    walk(site.method.function as unknown as AnyNode, (node) => {
      if (!is(node, "CallExpression")) return;
      const written = unwrap(node.callee);
      const callee = module.code.slice(written.start, written.end);
      const refuse = (kind: RefusedCall["kind"], message: string) =>
        calls.push({ node, lens: site.name, callee, kind, message });
      let named: ReturnType<typeof nameOf>;
      try {
        // A parameter or a local of the lens is not a name the linker follows, and is none of this rule's.
        named = nameOf(module, written, site.method.function);
      } catch (cause) {
        if (!(cause instanceof LensError)) throw cause;
        const [diagnostic] = cause.diagnostics;
        /* v8 ignore next -- @preserve: a LensError carries a diagnostic, and the fallback after ?. is there for the type checker */
        const reason = (diagnostic?.message ?? "").replace(/\.$/, "");
        refuse(
          "unresolved",
          `The build cannot tell what "${callee}" is, and refuses this call: ${reason}. A lens calls only what the build reads from source: internal(…) helpers, interface and library functions, and the package's built-ins.`,
        );
        return;
      }
      if (named?.kind === "declaration" && plainFunction(named.declaration))
        refuse(
          "plain",
          `"${callee}" is a plain JavaScript function, which a lens cannot call. Declare it with internal(…), or move its logic into the lens.`,
        );
    });
  }
  return calls;
}
