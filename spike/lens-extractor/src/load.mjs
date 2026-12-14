import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";

const QUERY = "?lens-slice";
const urlOf = (file) => `${pathToFileURL(file).href}${QUERY}`;

/**
 * Evaluates the slices in this process, each under its own file's URL (plus a query, so it never shares a
 * module record with the real module), and returns the roots' values. Keeping the URL keeps `import.meta`,
 * relative `contract()` paths and the stack positions the build maps solc errors with.
 */
export async function load({ roots, slices }) {
  const byUrl = new Map([...slices].map(([file, slice]) => [urlOf(file), slice]));
  const hooks = registerHooks({
    resolve(specifier, context, nextResolve) {
      const target = context.parentURL && byUrl.get(context.parentURL)?.edges.get(specifier);
      if (target?.kind === "local") return { url: urlOf(target.file), shortCircuit: true };
      return nextResolve(specifier, context);
    },
    load(url, context, nextLoad) {
      const slice = byUrl.get(url);
      if (!slice) return nextLoad(url, context);
      return { format: /\.m?js(\?|$)/.test(url) ? "module" : "module-typescript", source: slice.source, shortCircuit: true };
    },
  });
  try {
    const namespace = {};
    for (const [name, file] of roots) namespace[name] = (await import(urlOf(file)))[name];
    return namespace;
  } finally {
    hooks.deregister();
  }
}
