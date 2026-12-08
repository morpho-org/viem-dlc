// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// Reads a token's name, and an empty one from anything without it.
library MetadataLib {
    function name(address token) internal view returns (string memory) {
        (bool ok, bytes memory data) = token.staticcall(abi.encodeWithSignature("name()"));
        return ok && data.length >= 64 ? abi.decode(data, (string)) : "";
    }
}
