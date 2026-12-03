// The Vite application's entry.
import { QuoteLens } from "./lens";
import { step } from "./step";

const target = document.querySelector("#bytecode");
if (target) target.textContent = QuoteLens.bytecode;
const stepTarget = document.querySelector("#step");
if (stepTarget) stepTarget.textContent = step.bytecode;
