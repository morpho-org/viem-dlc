// A Node script, run through the import hook. The line it prints is how the outer test reads the
// bytecode the hook served.
import { QuoteLens } from "./src/lens.ts";
import { step } from "./src/step.ts";

// The lens written with lens({ … }), before the line the outer test reads last.
console.log(JSON.stringify({ name: step.name, abi: step.abi, bytecode: step.bytecode }));
console.log(JSON.stringify({ bytecode: QuoteLens.bytecode }));
