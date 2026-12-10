// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {Flow, IMarkets} from "./IMarkets.sol";

/// Markets whose every field derives from the id asked for.
contract MockMarkets is IMarkets {
    function market(bytes32 id) external view returns (Market memory market_) {
        market_.id = id;
        market_.params = new Params[](2);
        market_.params[0] = Params(address(this), 0.8 ether);
        market_.params[1] = Params(address(uint160(uint256(id))), uint256(id));
        market_.last = Flow(address(this), uint256(id) * 3);
    }

    function flow(bytes32 id) external view returns (Flow memory) {
        return Flow(address(this), uint256(id) * 2);
    }
}
