import { QuoteLens } from "@/lens";
import { step } from "@/step";

export default function Page() {
  return (
    <main>
      <h1>{QuoteLens.name}</h1>
      <code>{QuoteLens.bytecode}</code>
      <code>{step.bytecode}</code>
    </main>
  );
}
