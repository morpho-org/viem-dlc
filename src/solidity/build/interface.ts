import type { Abi, AbiFunction, AbiParameter } from "viem";

const needsDataLocation = (type: string) =>
  type === "bytes" || type === "string" || type.endsWith("]") || type.startsWith("tuple");

/**
 * An interface declaring every function of `abi`, overloads included, so a body can call its views
 * and take any function's `.selector`. Tuples become structs inside the interface, named after their
 * `internalType` where the ABI gives one.
 */
export function interfaceOf(id: string, abi: Abi): string {
  const structs = new Map<string, string>();
  const typeOf = (parameter: AbiParameter): string => {
    const tuple = /^tuple((?:\[\d*\])*)$/.exec(parameter.type);
    if (!tuple) return parameter.type;
    if (!("components" in parameter))
      throw new Error(`${parameter.type} ${parameter.name ?? ""}: a tuple without components`);
    const fields = parameter.components
      .map((component, i) => `${typeOf(component)} ${component.name || `_${i}`};`)
      .join(" ");
    const base = /struct (?:[\w$]+\.)*([\w$]+)/.exec(parameter.internalType ?? "")?.[1] ?? "Tuple";
    let name = base;
    for (let n = 1; structs.has(name) && structs.get(name) !== fields; n++) name = `${base}_${n}`;
    structs.set(name, fields);
    return name + tuple[1];
  };
  const parameter = (location: "memory" | "calldata") => (p: AbiParameter) =>
    needsDataLocation(p.type) ? `${typeOf(p)} ${location}` : typeOf(p);

  // Sorted by name and input types, so item order changes neither the text nor the tuples' names.
  const signature = (p: AbiParameter): string =>
    p.type.startsWith("tuple") && "components" in p
      ? `(${p.components.map(signature).join(",")})${p.type.slice("tuple".length)}`
      : p.type;
  const keyOf = (item: AbiFunction) => `${item.name}(${item.inputs.map(signature).join(",")})`;
  const items = abi
    .filter((item): item is AbiFunction => item.type === "function")
    .sort((a, b) => (keyOf(a) < keyOf(b) ? -1 : keyOf(a) > keyOf(b) ? 1 : 0));
  const functions = new Set<string>();
  for (const item of items) {
    const outputs = item.outputs.map(parameter("memory")).join(", ");
    const mutability = item.stateMutability === "nonpayable" ? "" : ` ${item.stateMutability}`;
    functions.add(
      `  function ${item.name}(${item.inputs.map(parameter("calldata")).join(", ")}) external${mutability}${outputs && ` returns (${outputs})`};`,
    );
  }
  return [
    `interface ${id} {`,
    ...[...structs].map(([name, fields]) => `  struct ${name} { ${fields} }`),
    ...functions,
    "}",
  ].join("\n");
}
