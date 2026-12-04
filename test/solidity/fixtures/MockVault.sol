// SPDX-License-Identifier: MIT
pragma solidity 0.8.36;

/// A synthetic ERC-4626-shaped vault: settable balances and rate, owners whose balance reverts,
/// an overloaded preview and tuple-returning views.
contract MockVault {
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
    mapping(address => bool) public blocked;
    mapping(bytes32 => Config) internal configs;
    uint256 public rate;
    uint256 public totalSupply;

    constructor(uint256 rate_) {
        rate = rate_;
    }

    function setBalances(address[] calldata owners, uint256[] calldata amounts) external {
        for (uint256 i; i < owners.length; i++) {
            totalSupply = totalSupply - shares[owners[i]] + amounts[i];
            shares[owners[i]] = amounts[i];
        }
    }

    function setBlocked(address owner, bool value) external {
        blocked[owner] = value;
    }

    function setConfig(bytes32 id, Config calldata value) external {
        configs[id] = value;
    }

    function asset() external view returns (address) {
        return address(this);
    }

    function decimals() external pure returns (uint8) {
        return 18;
    }

    function balanceOf(address owner) external view returns (uint256) {
        require(!blocked[owner], "blocked");
        return shares[owner];
    }

    function totalAssets() external view returns (uint256) {
        return totalSupply * rate;
    }

    function convertToAssets(uint256 amount) external view returns (uint256) {
        return amount * rate;
    }

    function convertToShares(uint256 assets) external view returns (uint256) {
        return assets / rate;
    }

    function previewRedeem(uint256 amount) external view returns (uint256) {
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

    function withdrawQueue() external pure returns (bytes32[] memory queue) {
        queue = new bytes32[](1);
    }
}
