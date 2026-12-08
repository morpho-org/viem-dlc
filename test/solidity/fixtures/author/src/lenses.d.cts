import type { Built } from "@morpho-org/viem-dlc/solidity" with { "resolution-mode": "import" };

import type * as lenses from "./lenses.js" with { "resolution-mode": "import" };

/** What `#lenses` is before anything is built: the built types of ./lenses.ts, which has no `.using`. */
declare const built: Built<typeof lenses>;
export = built;
