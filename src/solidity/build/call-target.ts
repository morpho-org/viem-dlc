/**
 * The one judgement of whether a module-level binding is a plain JavaScript function, which no lens can
 * call: a lens is compiled from source, and only what is declared with the package's builders compiles.
 *
 * The resolver asks it of every binding a lens names, and stops the build. The lint rule asks it of the
 * binding each call in a lens body is made to, and reports the call. Neither decides it again.
 */
import { is, unwrap } from "./ast.js";
import type { ModuleBinding } from "./types.js";

/**
 * How a binding declares a JavaScript function: as a function declaration, or as a variable whose
 * initializer is a function written in place. Undefined for every other binding. What a builder such as
 * internal(…) is given is no binding, so a helper is none of these.
 */
export const plainFunction = (binding: ModuleBinding): "declaration" | "expression" | undefined => {
  if (binding.kind === "function") return "declaration";
  const init = binding.kind === "variable" && binding.init ? unwrap(binding.init) : undefined;
  return is(init, "ArrowFunctionExpression") || is(init, "FunctionExpression") ? "expression" : undefined;
};
