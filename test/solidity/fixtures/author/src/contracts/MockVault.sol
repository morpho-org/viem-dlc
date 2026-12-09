// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

import {IVault} from "./IVault.sol";

/// A vault the fixture lenses read: settable balances, rate and configs, and owners whose balance reverts.
contract MockVault is IVault {
    struct Config {
        uint184 cap;
        bool enabled;
        uint64 removableAt;
    }

    struct MarketParams {
        address loanToken;
        address collateralToken;
        uint256 lltv;
    }

    struct Market {
        MarketParams params;
        Config config;
    }

    mapping(address => uint256) internal shares;
    mapping(address => bool) internal blocked;
    mapping(bytes32 => Config) internal configs;
    /// Storage slot 3, which the state-override test rewrites.
    uint256 internal rate;
    address[] internal adapterList;

    constructor(uint256 rate_) {
        rate = rate_;
    }

    function setBalances(address[] calldata owners, uint256[] calldata amounts) external {
        for (uint256 i; i < owners.length; i++) shares[owners[i]] = amounts[i];
    }

    function setAdapters(address[] calldata list) external {
        adapterList = list;
    }

    function setBlocked(address owner, bool value) external {
        blocked[owner] = value;
    }

    function setConfig(bytes32 id, Config calldata value) external {
        configs[id] = value;
    }

    function balanceOf(address owner) external view returns (uint256) {
        require(!blocked[owner], "blocked");
        return shares[owner];
    }

    function adapters() external view returns (address[] memory) {
        return adapterList;
    }

    function asset() external view returns (address) {
        return address(this);
    }

    function timelock(bytes4 selector) external pure returns (uint256) {
        return uint32(selector);
    }

    function name() external pure returns (string memory) {
        return "Mock Vault";
    }

    function submitCap(uint256) external {}

    function convertToAssets(uint256 amount) external view returns (uint256) {
        return amount * rate;
    }

    function previewRedeem(uint256 amount, address owner) external view returns (uint256) {
        return (amount < shares[owner] ? amount : shares[owner]) * rate;
    }

    function config(bytes32 id) external view returns (Config memory) {
        return configs[id];
    }

    function market(bytes32 id) external view returns (Market memory) {
        return Market(MarketParams(address(this), address(0), 0.86 ether), configs[id]);
    }
}
