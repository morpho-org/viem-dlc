// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// A transfer, declared at file level.
struct Flow {
    address from;
    uint256 amount;
}

/// Markets whose structs a lens returns as they are.
interface IMarkets {
    struct Params {
        address loan;
        uint256 lltv;
    }

    struct Market {
        bytes32 id;
        Params[] params;
        Flow last;
    }

    function market(bytes32 id) external view returns (Market memory);
    function flow(bytes32 id) external view returns (Flow memory);
}
