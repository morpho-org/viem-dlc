// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {IOracle} from "./IOracle.sol";

/// An oracle whose price is the asset's last byte, plus one.
contract MockOracle is IOracle {
    function price(address asset) external pure returns (uint256) {
        return uint8(uint160(asset)) + 1;
    }
}
