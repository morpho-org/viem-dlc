import type { Contract } from "@morpho-org/viem-dlc/solidity";

/**
 * A production-style ERC-4626 vault ABI: ERC-20 and ERC-4626 methods, events and errors, an
 * overloaded preview, and tuple, nested-tuple and tuple-array results.
 */
export const vaultAbi = [
  {
    type: "constructor",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "rate_",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "error",
    name: "ERC4626ExceededMaxRedeem",
    inputs: [
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "max",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "event",
    name: "Deposit",
    anonymous: false,
    inputs: [
      {
        name: "sender",
        type: "address",
        internalType: "address",
        indexed: true,
      },
      {
        name: "owner",
        type: "address",
        internalType: "address",
        indexed: true,
      },
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
        indexed: false,
      },
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
        indexed: false,
      },
    ],
  },
  {
    type: "event",
    name: "Transfer",
    anonymous: false,
    inputs: [
      {
        name: "from",
        type: "address",
        internalType: "address",
        indexed: true,
      },
      {
        name: "to",
        type: "address",
        internalType: "address",
        indexed: true,
      },
      {
        name: "value",
        type: "uint256",
        internalType: "uint256",
        indexed: false,
      },
    ],
  },
  {
    type: "function",
    name: "allowance",
    stateMutability: "view",
    inputs: [
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
      {
        name: "spender",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "approve",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "spender",
        type: "address",
        internalType: "address",
      },
      {
        name: "value",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "bool",
        internalType: "bool",
      },
    ],
  },
  {
    type: "function",
    name: "asset",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "address",
        internalType: "address",
      },
    ],
  },
  {
    type: "function",
    name: "balanceOf",
    stateMutability: "view",
    inputs: [
      {
        name: "account",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "config",
    stateMutability: "view",
    inputs: [
      {
        name: "id",
        type: "bytes32",
        internalType: "Id",
      },
    ],
    outputs: [
      {
        name: "",
        type: "tuple",
        internalType: "struct MarketConfig",
        components: [
          {
            name: "cap",
            type: "uint184",
            internalType: "uint184",
          },
          {
            name: "enabled",
            type: "bool",
            internalType: "bool",
          },
          {
            name: "removableAt",
            type: "uint64",
            internalType: "uint64",
          },
        ],
      },
    ],
  },
  {
    type: "function",
    name: "convertToAssets",
    stateMutability: "view",
    inputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "convertToShares",
    stateMutability: "view",
    inputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "decimals",
    stateMutability: "pure",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "uint8",
        internalType: "uint8",
      },
    ],
  },
  {
    type: "function",
    name: "deposit",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "receiver",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "market",
    stateMutability: "view",
    inputs: [
      {
        name: "id",
        type: "bytes32",
        internalType: "Id",
      },
    ],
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
              {
                name: "loanToken",
                type: "address",
                internalType: "address",
              },
              {
                name: "collateralToken",
                type: "address",
                internalType: "address",
              },
              {
                name: "lltv",
                type: "uint256",
                internalType: "uint256",
              },
            ],
          },
          {
            name: "config",
            type: "tuple",
            internalType: "struct MarketConfig",
            components: [
              {
                name: "cap",
                type: "uint184",
                internalType: "uint184",
              },
              {
                name: "enabled",
                type: "bool",
                internalType: "bool",
              },
              {
                name: "removableAt",
                type: "uint64",
                internalType: "uint64",
              },
            ],
          },
        ],
      },
    ],
  },
  {
    type: "function",
    name: "maxDeposit",
    stateMutability: "view",
    inputs: [
      {
        name: "",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "maxRedeem",
    stateMutability: "view",
    inputs: [
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "maxWithdraw",
    stateMutability: "view",
    inputs: [
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "mint",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "receiver",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "name",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "string",
        internalType: "string",
      },
    ],
  },
  {
    type: "function",
    name: "pendingCaps",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "tuple[]",
        internalType: "struct PendingUint192[]",
        components: [
          {
            name: "value",
            type: "uint192",
            internalType: "uint192",
          },
          {
            name: "validAt",
            type: "uint64",
            internalType: "uint64",
          },
        ],
      },
    ],
  },
  {
    type: "function",
    name: "previewDeposit",
    stateMutability: "view",
    inputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "previewRedeem",
    stateMutability: "view",
    inputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "previewRedeem",
    stateMutability: "view",
    inputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "previewWithdraw",
    stateMutability: "view",
    inputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "redeem",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "receiver",
        type: "address",
        internalType: "address",
      },
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "submitCap",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "marketParams",
        type: "tuple",
        internalType: "struct MarketConfig",
        components: [
          {
            name: "cap",
            type: "uint184",
            internalType: "uint184",
          },
          {
            name: "enabled",
            type: "bool",
            internalType: "bool",
          },
          {
            name: "removableAt",
            type: "uint64",
            internalType: "uint64",
          },
        ],
      },
      {
        name: "newSupplyCap",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [],
  },
  {
    type: "function",
    name: "symbol",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "string",
        internalType: "string",
      },
    ],
  },
  {
    type: "function",
    name: "totalAssets",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "totalManagedAssets",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "totalSupply",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "transfer",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "to",
        type: "address",
        internalType: "address",
      },
      {
        name: "value",
        type: "uint256",
        internalType: "uint256",
      },
    ],
    outputs: [
      {
        name: "",
        type: "bool",
        internalType: "bool",
      },
    ],
  },
  {
    type: "function",
    name: "withdraw",
    stateMutability: "nonpayable",
    inputs: [
      {
        name: "assets",
        type: "uint256",
        internalType: "uint256",
      },
      {
        name: "receiver",
        type: "address",
        internalType: "address",
      },
      {
        name: "owner",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "shares",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "withdrawQueue",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "bytes32[]",
        internalType: "Id[]",
      },
    ],
  },
] as const;

export const tokenAbi = [
  {
    type: "function",
    name: "balanceOf",
    stateMutability: "view",
    inputs: [
      {
        name: "account",
        type: "address",
        internalType: "address",
      },
    ],
    outputs: [
      {
        name: "",
        type: "uint256",
        internalType: "uint256",
      },
    ],
  },
  {
    type: "function",
    name: "decimals",
    stateMutability: "view",
    inputs: [],
    outputs: [
      {
        name: "",
        type: "uint8",
        internalType: "uint8",
      },
    ],
  },
] as const;

export type Vault = Contract<typeof vaultAbi>;
export type Token = Contract<typeof tokenAbi>;
