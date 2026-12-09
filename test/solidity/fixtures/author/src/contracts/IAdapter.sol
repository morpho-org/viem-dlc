// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// Where a vault allocates.
interface IAdapter {
    function realAssets() external view returns (uint256);
}
