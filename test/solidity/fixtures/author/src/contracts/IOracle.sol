// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// Prices an asset.
interface IOracle {
    function price(address asset) external view returns (uint256);
}
