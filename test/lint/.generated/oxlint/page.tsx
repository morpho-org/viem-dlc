import "./setup.ts";
import { view as lens } from "@morpho-org/viem-dlc/solidity";

import { abi } from "./abis.ts";

export const answerOf = lens("answerOf(uint256 x) returns (uint256)").using({})`return x;`;

(abi as unknown[]).push({ extra: true });

export function local(abi: unknown[]) {
  abi.push(1);
}

export default function Page(props: { n: number }) {
  return <div>{props.n}</div>;
}
