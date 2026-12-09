import { parseAbi } from "viem";

/** A tuple result with its Solidity struct name, which the generated interface reuses. */
const config = {
  name: "config",
  type: "tuple",
  internalType: "struct MarketConfig",
  components: [
    { name: "cap", type: "uint184" },
    { name: "enabled", type: "bool" },
    { name: "removableAt", type: "uint64" },
  ],
} as const;

/**
 * A production-style ERC-4626 vault ABI: ERC-20 and ERC-4626 methods, events and errors, an
 * overloaded preview, and tuple, nested-tuple and tuple-array results.
 */
export const vaultAbi = [
  ...parseAbi([
    "constructor(uint256 rate_)",
    "error ERC4626ExceededMaxRedeem(address owner, uint256 shares, uint256 max)",
    "event Deposit(address indexed sender, address indexed owner, uint256 assets, uint256 shares)",
    "event Transfer(address indexed from, address indexed to, uint256 value)",
    "function allowance(address owner, address spender) view returns (uint256)",
    "function approve(address spender, uint256 value) returns (bool)",
    "function asset() view returns (address)",
    "function balanceOf(address account) view returns (uint256)",
    "function convertToAssets(uint256 shares) view returns (uint256)",
    "function convertToShares(uint256 assets) view returns (uint256)",
    "function decimals() pure returns (uint8)",
    "function deposit(uint256 assets, address receiver) returns (uint256 shares)",
    "function maxRedeem(address owner) view returns (uint256)",
    "function name() view returns (string)",
    "struct PendingUint192 { uint192 value; uint64 validAt; }",
    "function pendingCaps() view returns (PendingUint192[])",
    "function previewRedeem(uint256 shares) view returns (uint256)",
    "function previewRedeem(uint256 shares, address owner) view returns (uint256)",
    "function redeem(uint256 shares, address receiver, address owner) returns (uint256 assets)",
    "struct Cap { uint184 cap; bool enabled; uint64 removableAt; }",
    "function submitCap(Cap marketParams, uint256 newSupplyCap)",
    "function totalAssets() view returns (uint256 totalManagedAssets)",
    "function withdrawQueue() view returns (bytes32[])",
  ]),
  {
    type: "function",
    name: "config",
    stateMutability: "view",
    inputs: [{ name: "id", type: "bytes32" }],
    outputs: [{ ...config, name: "" }],
  },
  {
    type: "function",
    name: "market",
    stateMutability: "view",
    inputs: [{ name: "id", type: "bytes32" }],
    outputs: [
      {
        name: "",
        type: "tuple",
        internalType: "struct IVault.Market",
        components: [
          {
            name: "params",
            type: "tuple",
            internalType: "struct MarketParams",
            components: [
              { name: "loanToken", type: "address" },
              { name: "collateralToken", type: "address" },
              { name: "lltv", type: "uint256" },
            ],
          },
          config,
        ],
      },
    ],
  },
] as const;

export const tokenAbi = parseAbi([
  "function balanceOf(address account) view returns (uint256)",
  "function decimals() view returns (uint8)",
]);
