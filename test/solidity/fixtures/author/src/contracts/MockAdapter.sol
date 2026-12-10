// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {IAdapter} from "./IAdapter.sol";

/// An adapter holding a fixed amount.
contract MockAdapter is IAdapter {
    uint256 public immutable realAssets;

    constructor(uint256 assets) {
        realAssets = assets;
    }
}
