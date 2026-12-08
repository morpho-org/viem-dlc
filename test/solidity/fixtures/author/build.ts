import { buildLenses } from "@morpho-org/viem-dlc/solidity/build";

import * as lenses from "./src/lenses.ts";

buildLenses(lenses, "generated");
