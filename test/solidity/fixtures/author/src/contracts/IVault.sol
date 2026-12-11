// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// What the lenses read of a vault found per item.
interface IVault {
    function balanceOf(address owner) external view returns (uint256);
    function adapters() external view returns (address[] memory);
    function asset() external view returns (address);
    function timelock(bytes4 selector) external view returns (uint256);
    function name() external view returns (string memory);
    function submitCap(uint256 cap) external;
}
