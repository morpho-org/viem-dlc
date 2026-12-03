// Run by Vitest inside the fixture project. The line it prints is how the outer test reads the
// bytecode the host served.
import { expect, it } from "vitest";

import { QuoteLens } from "./lens";
import { step } from "./step";

it("the lens is compiled", () => {
  expect(QuoteLens.name).toBe("QuoteLens");
  // The lens written with lens({ … }), before the line the outer test reads last.
  console.log(JSON.stringify({ name: step.name, abi: step.abi, bytecode: step.bytecode }));
  console.log(JSON.stringify({ bytecode: QuoteLens.bytecode }));
});
