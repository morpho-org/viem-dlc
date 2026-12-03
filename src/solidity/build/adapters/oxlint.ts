/**
 * "./solidity/oxlint": an Oxlint JS plugin, named viem-dlc, with one rule.
 *
 * no-js-call-in-lens reports a call a lens body makes to a plain JavaScript function, at the call. The
 * build refuses the same call, where the function is declared: the rule only brings the error to the
 * editor, and to the line that has to change. It asks the build's own code what a lens is, what a callee
 * names and whether that is a plain function, so the two cannot disagree. With the rule off, the build
 * refuses the call as before.
 *
 * Oxlint gives a JS rule no types, and the rule needs none: it follows imports and re-exports as the
 * build does, by reading the modules from disk. It never runs one.
 *
 * .oxlintrc.json:
 *
 *   {
 *     "jsPlugins": ["@morpho-org/viem-dlc/solidity/oxlint"],
 *     "rules": { "viem-dlc/no-js-call-in-lens": "error" }
 *   }
 *
 * Written against the ESLint-compatible plugin API of Oxlint 1.95. Like the Node hook and the check
 * command, it needs the optional peers oxc-parser, oxc-resolver and @typescript-eslint/scope-manager.
 */
import fs from "node:fs";

import { LensError } from "../errors.js";
import { mentionsPackage } from "../find.js";
import { refusedCalls } from "../lint.js";
import { parseModule } from "../module.js";
import { moduleLoader } from "../transform.js";
import type { SourceModule } from "../types.js";

import { resolveSync } from "./node-resolve.js";

/** What the rule reads of the context Oxlint gives it. */
interface RuleContext {
  /** The absolute path of the file on disk. */
  readonly physicalFilename: string;
  readonly sourceCode: {
    readonly text: string;
    getLocFromIndex(index: number): { line: number; column: number };
  };
  report(descriptor: {
    messageId: string;
    data: Record<string, string>;
    loc: { start: { line: number; column: number }; end: { line: number; column: number } };
  }): void;
}

const noJsCallInLens = {
  meta: {
    type: "problem",
    docs: {
      description:
        "Disallow calls from a lens body to plain JavaScript functions, which the build refuses. A lens calls internal(…) helpers, interface and library functions, and the package's built-ins.",
    },
    // The text is the build half's, so the two say the same thing.
    messages: { plain: "{{message}}", unresolved: "{{message}}" },
    schema: [],
  },
  create(context: RuleContext) {
    return {
      Program() {
        const { text } = context.sourceCode;
        if (!mentionsPackage(text)) return;
        const file = context.physicalFilename;
        const parsed = new Map<string, SourceModule>();
        let module: SourceModule;
        try {
          module = parseModule(file, text);
        } catch (cause) {
          // A module the build cannot parse is the build's to report.
          if (cause instanceof LensError) return;
          throw cause;
        }
        parsed.set(file, module);
        const loader = moduleLoader({
          resolveImport: (specifier, importer) => resolveSync(specifier, importer),
          readFile: (path) => fs.readFileSync(path, "utf8"),
          parsed,
          onLoad() {},
          onManifest() {},
          lens: () => undefined,
        });
        for (const call of refusedCalls(module, loader))
          context.report({
            messageId: call.kind,
            data: { message: call.message },
            loc: {
              start: context.sourceCode.getLocFromIndex(call.node.start),
              end: context.sourceCode.getLocFromIndex(call.node.end),
            },
          });
      },
    };
  },
};

export default {
  meta: { name: "viem-dlc" },
  rules: { "no-js-call-in-lens": noJsCallInLens },
};
