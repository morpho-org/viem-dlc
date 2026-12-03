/**
 * Fixture pairs for what a lens does with the outside world: interfaces and the handles made from them,
 * selectors and encoded calls, libraries, lenses that call other lenses, try/catch, and the built-ins a
 * body can name. Each fixture is a TypeScript snippet of one or more lenses, and for each lens the Solidity
 * a person wrote for it; see ./helpers/harness.ts for what is compared. The contracts a lens calls are in
 * ./helpers/mocks.ts.
 */
import { encodeAbiParameters, keccak256, parseAbiParameters, toFunctionSelector, zeroAddress } from "viem";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { type CallOutcome, type Evm, requireAnvil, startAnvil } from "./helpers/anvil.js";
import { buildSnippet, compilePair, expectSameAst, expectSameExecution, type FixtureCall } from "./helpers/harness.js";
import { deployMocks, type Mocks } from "./helpers/mocks.js";

const HOLDER = "0x00000000000000000000000000000000000004d2";
const OTHER = "0x0000000000000000000000000000000000010932";
const WAD = 10n ** 18n;

/** One lens of a fixture: the Solidity a person wrote for it, and the calls both sides answer. */
interface ExternalPair {
  solidity: string;
  calls(mocks: Mocks): FixtureCall[];
}

/** A snippet and each lens it holds, by the lens's contract name. */
interface ExternalFixture {
  ts: string;
  lenses: Record<string, ExternalPair>;
}

const ITOKEN_FULL = `
  interface IToken {
      function balanceOf(address) external view returns (uint256);
      function totalSupply() external view returns (uint256);
      function decimals() external view returns (uint8);
      function symbol() external view returns (string memory);
  }
`;
const IFEED_FULL = `
  interface IFeed {
      function price(address) external view returns (uint256);
      function describe(bytes calldata) external view returns (bytes memory);
      function gasLeft() external view returns (uint256);
      function validate(address) external view;
  }
`;
const ITOKEN_CALLDATA = `
  interface IToken {
      function balanceOf(address) external view returns (uint256);
      function totalSupply() external view returns (uint256);
      function allowance(address, address) external view returns (uint256);
  }
`;
const FIXED_POINT = `
  library FixedPoint {
      function mulWad(uint256 x, uint256 y) internal pure returns (uint256) {
          return x * y / 10 ** 18;
      }

      function divWad(uint256 x, uint256 y) internal pure returns (uint256) {
          require(y != 0, "division by zero");
          return x * 10 ** 18 / y;
      }

      function square(uint256 x) internal pure returns (uint256) {
          return FixedPoint.mulWad(x, x);
      }
  }
`;
const QUOTE = `
  struct Quote {
      uint256 price;
      bool ok;
  }
`;
const PRICE = `
  function price(uint256 x) internal view returns (uint256) {
      require(x != 0, "nothing to price");
      return x * 3;
  }
`;
const IFEED_TRY = `
  interface IFeed {
      function price(address) external view returns (uint256);
      function spin() external view returns (uint256);
  }
`;
const READING_TRY = `
  struct Reading {
      uint256 price;
      bool failed;
      uint256 r;
  }
`;
const CHECK = `
  function check(uint256 x) public view returns (uint256) {
      require(x < 10, "too large");
      return x;
  }
`;
const ITOKEN_BALANCE = `
  interface IToken {
      function balanceOf(address) external view returns (uint256);
  }
`;
const IFEED_LATEST = `
  interface IFeed {
      function latest(address) external view returns (uint256, uint64);
  }
`;
const DIVISION = `
  library Division {
      function divRem(uint256 a, uint256 b) internal pure returns (uint256, uint256) {
          return (a / b, a % b);
      }
  }
`;

const fixtures = {
  "an interface, handles, and calls through them": {
    ts: `
      import { address, bytes, iface, lens, string, Struct, uint8, uint256, view } from "@morpho-org/viem-dlc/solidity";

      const IToken = iface({
        balanceOf: view(address).returns(uint256),
        totalSupply: view().returns(uint256),
        decimals: view().returns(uint8),
        symbol: view().returns(string),
      });
      const IFeed = iface({
        price: view(address).returns(uint256),
        describe: view(bytes).returns(bytes),
        gasLeft: view().returns(uint256),
        validate: view(address),
      });

      class Reading extends Struct({
        token: IToken,
        balance: uint256,
        supply: uint256,
        decimals: uint8,
        symbol: string,
        value: uint256,
      }) {}

      export const HandleLens = lens({
        read(tokenAddress: address, feedAddress: address, holder: address): Reading {
          const token = IToken(tokenAddress);
          const feed = IFeed(feedAddress);
          feed.validate(holder);
          const o = new Reading();
          o.token = token;
          const balance = token.balanceOf(holder);
          o.balance = balance;
          const same = IToken(address(token));
          o.supply = same.totalSupply();
          const decimals = IToken(address(token)).decimals();
          o.decimals = decimals;
          const symbol = o.token.symbol();
          o.symbol = symbol;
          o.value = balance * feed.price(address(token));
          return o;
        },
      });

      export const DescribeLens = lens({
        describe(feed: address, tag: bytes): bytes {
          const text = IFeed(feed).describe(tag);
          return text;
        },
      });

      export const CappedLens = lens({
        capped(feed: address, gas: uint256): uint256 {
          return IFeed(feed, { gas: 50_000 }).gasLeft() + IFeed(feed, { gas }).gasLeft();
        },
      });
    `,
    lenses: {
      HandleLens: {
        solidity: `
          struct Reading {
              IToken token;
              uint256 balance;
              uint256 supply;
              uint8 decimals;
              string symbol;
              uint256 value;
          }
          ${ITOKEN_FULL}
          ${IFEED_FULL}
          contract HandleLens {
              function read(address tokenAddress, address feedAddress, address holder) external view returns (Reading memory) {
                  IToken token = IToken(tokenAddress);
                  IFeed feed = IFeed(feedAddress);
                  feed.validate(holder);
                  Reading memory o;
                  o.token = token;
                  uint256 balance = token.balanceOf(holder);
                  o.balance = balance;
                  IToken same = IToken(address(token));
                  o.supply = same.totalSupply();
                  uint8 decimals = IToken(address(token)).decimals();
                  o.decimals = decimals;
                  string memory symbol = o.token.symbol();
                  o.symbol = symbol;
                  o.value = balance * feed.price(address(token));
                  return o;
              }
          }
        `,
        calls: ({ token, feed, broken, empty }) => [
          { functionName: "read", args: [token, feed, HOLDER] },
          { functionName: "read", args: [token, feed, OTHER] },
          { functionName: "read", args: [token, feed, zeroAddress] },
          // A call to an account whose calls revert carries the revert out, and one to an account with no code reverts empty.
          { functionName: "read", args: [broken, feed, HOLDER] },
          { functionName: "read", args: [empty, feed, HOLDER] },
        ],
      },
      DescribeLens: {
        solidity: `
          ${IFEED_FULL}
          contract DescribeLens {
              function describe(address feed, bytes calldata tag) external view returns (bytes memory) {
                  bytes memory text = IFeed(feed).describe(tag);
                  return text;
              }
          }
        `,
        calls: ({ feed }) => [{ functionName: "describe", args: [feed, "0x1234"] }],
      },
      CappedLens: {
        solidity: `
          ${IFEED_FULL}
          contract CappedLens {
              function capped(address feed, uint256 gas) external view returns (uint256) {
                  return IFeed(feed).gasLeft{gas: 50000}() + IFeed(feed).gasLeft{gas: gas}();
              }
          }
        `,
        calls: ({ feed }) => [
          { functionName: "capped", args: [feed, 30_000n] },
          { functionName: "capped", args: [feed, 90_000n] },
        ],
      },
    },
  },
  "a selector and an encoded call": {
    ts: `
      import { address, bool, bytes, bytes4, iface, lens, uint256, view } from "@morpho-org/viem-dlc/solidity";

      const IToken = iface({
        balanceOf: view(address).returns(uint256),
        totalSupply: view().returns(uint256),
        allowance: view(address, address).returns(uint256),
      });

      export const SelectorLens = lens({
        balanceOfSelector(): bytes4 {
          const selector = IToken.balanceOf.selector;
          return selector;
        },
      });

      export const AllowanceSelectorLens = lens({
        isAllowance(selector: bytes4): bool {
          return selector == IToken.allowance.selector;
        },
      });

      export const BalanceOfCallLens = lens({
        balanceOfCall(holder: address): bytes {
          const data = IToken.balanceOf.encode(holder);
          return data;
        },
      });

      export const TotalSupplyCallLens = lens({
        totalSupplyCall(): bytes {
          return IToken.totalSupply.encode();
        },
      });

      export const AllowanceCallLens = lens({
        allowanceCall(owner: address, spender: address): bytes {
          return IToken.allowance.encode(owner, spender);
        },
      });
    `,
    lenses: {
      SelectorLens: {
        solidity: `
          ${ITOKEN_CALLDATA}
          contract SelectorLens {
              function balanceOfSelector() external view returns (bytes4) {
                  bytes4 selector = IToken.balanceOf.selector;
                  return selector;
              }
          }
        `,
        calls: () => [{ functionName: "balanceOfSelector" }],
      },
      AllowanceSelectorLens: {
        solidity: `
          ${ITOKEN_CALLDATA}
          contract AllowanceSelectorLens {
              function isAllowance(bytes4 selector) external view returns (bool) {
                  return selector == IToken.allowance.selector;
              }
          }
        `,
        calls: () => [
          { functionName: "isAllowance", args: [toFunctionSelector("allowance(address,address)")] },
          { functionName: "isAllowance", args: [toFunctionSelector("balanceOf(address)")] },
        ],
      },
      BalanceOfCallLens: {
        solidity: `
          ${ITOKEN_CALLDATA}
          contract BalanceOfCallLens {
              function balanceOfCall(address holder) external view returns (bytes memory) {
                  bytes memory data = abi.encodeCall(IToken.balanceOf, (holder));
                  return data;
              }
          }
        `,
        calls: () => [{ functionName: "balanceOfCall", args: [HOLDER] }],
      },
      TotalSupplyCallLens: {
        solidity: `
          ${ITOKEN_CALLDATA}
          contract TotalSupplyCallLens {
              function totalSupplyCall() external view returns (bytes memory) {
                  return abi.encodeCall(IToken.totalSupply, ());
              }
          }
        `,
        calls: () => [{ functionName: "totalSupplyCall" }],
      },
      AllowanceCallLens: {
        solidity: `
          ${ITOKEN_CALLDATA}
          contract AllowanceCallLens {
              function allowanceCall(address owner, address spender) external view returns (bytes memory) {
                  return abi.encodeCall(IToken.allowance, (owner, spender));
              }
          }
        `,
        calls: () => [{ functionName: "allowanceCall", args: [HOLDER, OTHER] }],
      },
    },
  },
  "libraries, called from an entry point, a helper and each other": {
    ts: `
      import { internal, lens, library, pure, require, uint256 } from "@morpho-org/viem-dlc/solidity";

      const WAD = 10n ** 18n;

      const FixedPoint = library("FixedPoint", {
        mulWad: pure(uint256, uint256).returns(uint256),
        divWad: pure(uint256, uint256).returns(uint256),
        square: pure(uint256).returns(uint256),
      }).implementation({
        mulWad: (x, y) => (x * y) / WAD,
        divWad(x, y) {
          require(y != 0n, "division by zero");
          return (x * WAD) / y;
        },
        square: (x) => FixedPoint.mulWad(x, x),
      });

      const Interest = library("Interest", {
        compound: pure(uint256, uint256).returns(uint256),
      }).implementation({
        compound(principal, rate) {
          const once = FixedPoint.mulWad(principal, WAD + rate);
          return FixedPoint.mulWad(once, WAD + rate);
        },
      });

      const half = internal(pure(uint256).returns(uint256), (x) => FixedPoint.divWad(x, 2n * WAD));

      export const CompoundLens = lens({
        compound(principal: uint256, rate: uint256): uint256 {
          return Interest.compound(principal, rate);
        },
      });

      export const HalfSquareLens = lens({
        halfSquare(x: uint256): uint256 {
          const squared = FixedPoint.square(x);
          return half(squared);
        },
      });

      export const RatioLens = lens({
        ratio(x: uint256, y: uint256): uint256 {
          return FixedPoint.divWad(x, y);
        },
      });
    `,
    lenses: {
      CompoundLens: {
        solidity: `
          ${FIXED_POINT}
          library Interest {
              function compound(uint256 principal, uint256 rate) internal pure returns (uint256) {
                  uint256 once = FixedPoint.mulWad(principal, 10 ** 18 + rate);
                  return FixedPoint.mulWad(once, 10 ** 18 + rate);
              }
          }

          contract CompoundLens {
              function compound(uint256 principal, uint256 rate) external view returns (uint256) {
                  return Interest.compound(principal, rate);
              }
          }
        `,
        calls: () => [{ functionName: "compound", args: [1000n * WAD, WAD / 10n] }],
      },
      HalfSquareLens: {
        solidity: `
          ${FIXED_POINT}
          contract HalfSquareLens {
              function halfSquare(uint256 x) external view returns (uint256) {
                  uint256 squared = FixedPoint.square(x);
                  return half(squared);
              }

              function half(uint256 x) internal pure returns (uint256) {
                  return FixedPoint.divWad(x, 2 * 10 ** 18);
              }
          }
        `,
        calls: () => [
          { functionName: "halfSquare", args: [3n * WAD] },
          { functionName: "halfSquare", args: [2n ** 200n] },
        ],
      },
      RatioLens: {
        solidity: `
          ${FIXED_POINT}
          contract RatioLens {
              function ratio(uint256 x, uint256 y) external view returns (uint256) {
                  return FixedPoint.divWad(x, y);
              }
          }
        `,
        calls: () => [
          { functionName: "ratio", args: [WAD, 3n * WAD] },
          { functionName: "ratio", args: [WAD, 0n] },
        ],
      },
    },
  },
  // Each lens called by name is an internal function of its caller: the call that was this.price(x) is price(x).
  "an external call to the lens itself": {
    ts: `
      import { bool, lens, require, Struct, uint256 } from "@morpho-org/viem-dlc/solidity";

      class Quote extends Struct({ price: uint256, ok: bool }) {}

      export const PriceLens = lens({
        price(x: uint256): uint256 {
          require(x != 0n, "nothing to price");
          return x * 3n;
        },
      });

      export const QuoteLens = lens({
        quote(x: uint256): Quote {
          const o = new Quote();
          const priced = PriceLens(x);
          o.price = priced;
          o.ok = true;
          return o;
        },
      });

      export const TwiceLens = lens({
        twice(x: uint256): uint256 {
          const quoted = QuoteLens(x);
          return quoted.price * 2n;
        },
      });
    `,
    lenses: {
      PriceLens: {
        solidity: `
          contract PriceLens {
              function price(uint256 x) external view returns (uint256) {
                  require(x != 0, "nothing to price");
                  return x * 3;
              }
          }
        `,
        calls: () => [{ functionName: "price", args: [5n] }],
      },
      QuoteLens: {
        solidity: `
          ${QUOTE}
          contract QuoteLens {
              function quote(uint256 x) external view returns (Quote memory) {
                  Quote memory o;
                  uint256 priced = price(x);
                  o.price = priced;
                  o.ok = true;
                  return o;
              }
              ${PRICE}
          }
        `,
        calls: () => [{ functionName: "quote", args: [5n] }],
      },
      TwiceLens: {
        solidity: `
          ${QUOTE}
          contract TwiceLens {
              function twice(uint256 x) external view returns (uint256) {
                  Quote memory quoted = quote(x);
                  return quoted.price * 2;
              }
              ${PRICE}
              function quote(uint256 x) internal view returns (Quote memory) {
                  Quote memory o;
                  uint256 priced = price(x);
                  o.price = priced;
                  o.ok = true;
                  return o;
              }
          }
        `,
        calls: () => [
          { functionName: "twice", args: [5n] },
          // The revert of the innermost lens is carried out through both lenses that call it.
          { functionName: "twice", args: [0n] },
        ],
      },
    },
  },

  // A try around a call of another lens makes the call external, as this.check(x), and that lens's method
  // public: called outside a try, the same function is called internally.
  "try and catch, around one external call": {
    ts: `
      import { address, bool, iface, lens, require, Struct, uint256, view } from "@morpho-org/viem-dlc/solidity";

      const IFeed = iface({
        price: view(address).returns(uint256),
        spin: view().returns(uint256),
      });

      class Reading extends Struct({ price: uint256, failed: bool, r: uint256 }) {}

      export const PriceOrLens = lens({
        priceOr(feedAddress: address, token: address, otherwise: uint256): uint256 {
          const feed = IFeed(feedAddress);
          let price = 0n;
          try {
            price = feed.price(token);
          } catch {
            price = otherwise;
          }
          return price;
        },
      });

      export const ReadLens = lens({
        read(feed: address, token: address): Reading {
          const o = new Reading();
          let r = 0n;
          try {
            o.price = IFeed(feed).price(token);
          } catch {
            o.failed = true;
          }
          try {
            o.r = IFeed(feed).price(token);
          } catch {}
          try {
            r = IFeed(feed).price(token);
          } catch {
            r = 1n;
          }
          o.r += r;
          return o;
        },
      });

      export const CheckLens = lens({
        check(x: uint256): uint256 {
          require(x < 10n, "too large");
          return x;
        },
      });

      export const CheckedLens = lens({
        checked(x: uint256): bool {
          try {
            CheckLens(x);
          } catch {
            return false;
          }
          return true;
        },
      });

      export const ClampedLens = lens({
        clamped(x: uint256): uint256 {
          let r = 9n;
          try {
            r = CheckLens(x);
          } catch {}
          return CheckLens(r);
        },
      });

      export const BoundedLens = lens({
        bounded(feed: address, gas: uint256): uint256 {
          let spun = 0n;
          try {
            spun = IFeed(feed, { gas }).spin();
          } catch {
            spun = 7n;
          }
          return spun;
        },
      });

      export const WrappedLens = lens({
        wrapped(feed: address, token: address): Reading {
          const r = new Reading();
          try {
            (r as Reading).price = IFeed(feed).price(token);
          } catch {}
          return r;
        },
      });
    `,
    lenses: {
      PriceOrLens: {
        solidity: `
          ${IFEED_TRY}
          contract PriceOrLens {
              function priceOr(address feedAddress, address token, uint256 otherwise) external view returns (uint256) {
                  IFeed feed = IFeed(feedAddress);
                  uint256 price = 0;
                  try feed.price(token) returns (uint256 r) {
                      price = r;
                  } catch {
                      price = otherwise;
                  }
                  return price;
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "priceOr", args: [feed, token, 9n] },
          { functionName: "priceOr", args: [broken, token, 9n] },
        ],
      },
      ReadLens: {
        solidity: `
          ${READING_TRY}
          ${IFEED_TRY}
          contract ReadLens {
              function read(address feed, address token) external view returns (Reading memory) {
                  Reading memory o;
                  uint256 r = 0;
                  try IFeed(feed).price(token) returns (uint256 r) {
                      o.price = r;
                  } catch {
                      o.failed = true;
                  }
                  try IFeed(feed).price(token) returns (uint256 r) {
                      o.r = r;
                  } catch {}
                  try IFeed(feed).price(token) returns (uint256 r_) {
                      r = r_;
                  } catch {
                      r = 1;
                  }
                  o.r += r;
                  return o;
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "read", args: [feed, token] },
          { functionName: "read", args: [broken, token] },
        ],
      },
      CheckLens: {
        solidity: `
          contract CheckLens {
              function check(uint256 x) external view returns (uint256) {
                  require(x < 10, "too large");
                  return x;
              }
          }
        `,
        calls: () => [
          { functionName: "check", args: [3n] },
          { functionName: "check", args: [30n] },
        ],
      },
      CheckedLens: {
        solidity: `
          contract CheckedLens {
              function checked(uint256 x) external view returns (bool) {
                  try this.check(x) {} catch {
                      return false;
                  }
                  return true;
              }
              ${CHECK}
          }
        `,
        calls: () => [
          { functionName: "checked", args: [3n] },
          { functionName: "checked", args: [30n] },
        ],
      },
      ClampedLens: {
        solidity: `
          contract ClampedLens {
              function clamped(uint256 x) external view returns (uint256) {
                  uint256 r = 9;
                  try this.check(x) returns (uint256 r_) {
                      r = r_;
                  } catch {}
                  return check(r);
              }
              ${CHECK}
          }
        `,
        calls: () => [
          { functionName: "clamped", args: [3n] },
          { functionName: "clamped", args: [30n] },
          // The method a try calls is in the ABI of the lens that calls it.
          { functionName: "check", args: [3n] },
          { functionName: "check", args: [30n] },
        ],
      },
      BoundedLens: {
        solidity: `
          ${IFEED_TRY}
          contract BoundedLens {
              function bounded(address feed, uint256 gas) external view returns (uint256) {
                  uint256 spun = 0;
                  try IFeed(feed).spin{gas: gas}() returns (uint256 r) {
                      spun = r;
                  } catch {
                      spun = 7;
                  }
                  return spun;
              }
          }
        `,
        // The callee runs out of the gas it was given, and the lens goes on with what it kept.
        calls: ({ feed }) => [{ functionName: "bounded", args: [feed, 30_000n] }],
      },
      WrappedLens: {
        solidity: `
          ${READING_TRY}
          ${IFEED_TRY}
          contract WrappedLens {
              function wrapped(address feed, address token) external view returns (Reading memory) {
                  Reading memory r;
                  try IFeed(feed).price(token) returns (uint256 r_) {
                      r.price = r_;
                  } catch {}
                  return r;
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "wrapped", args: [feed, token] },
          { functionName: "wrapped", args: [broken, token] },
        ],
      },
    },
  },

  "the built-ins a body can name": {
    ts: `
      import {
        abi, address, array, block, bool, bytes, bytes32, codeSize, gasleft, iface, keccak256, lens, staticcall,
        Struct, uint128, uint256, view,
      } from "@morpho-org/viem-dlc/solidity";

      const IToken = iface({ balanceOf: view(address).returns(uint256) });

      class Point extends Struct({ x: uint128, y: uint128 }) {}

      export const TimestampLens = lens({
        timestamp(): uint256 {
          const time = block.timestamp;
          return time;
        },
      });

      export const NumberLens = lens({
        number(): uint256 {
          const height = block.number;
          return height;
        },
      });

      export const SpentLens = lens({
        spent(): uint256 {
          const before = gasleft();
          return before - gasleft();
        },
      });

      export const HashLens = lens({
        hash(token: address, amount: uint256): bytes32 {
          const data = abi.encode(token, amount);
          const id = keccak256(data);
          return id;
        },
      });

      export const RoundTripLens = lens({
        roundTrip(x: uint256): uint256 {
          const y = abi.decode(abi.encode(x), [uint256]);
          return y;
        },
      });

      export const PointLens = lens({
        point(data: bytes): Point {
          const p = abi.decode(data, [Point]);
          return p;
        },
      });

      export const ListLens = lens({
        list(data: bytes): array<uint256> {
          const xs = abi.decode(data, [[uint256]]);
          return xs;
        },
      });

      export const PairLens = lens({
        pair(data: bytes): [uint256, address] {
          return abi.decode(data, [uint256, address]);
        },
      });

      export const TokenOfLens = lens({
        tokenOf(data: bytes): address {
          const token = abi.decode(data, [IToken]);
          return address(token);
        },
      });

      export const ProbeLens = lens({
        probe(token: address, holder: address): [bool, bytes] {
          return staticcall(token, IToken.balanceOf.encode(holder));
        },
      });

      export const ProbeCappedLens = lens({
        probeCapped(token: address, holder: address, gas: uint256): [bool, bytes] {
          return staticcall(token, IToken.balanceOf.encode(holder), { gas });
        },
      });

      export const SizeLens = lens({
        size(account: address): uint256 {
          const size = codeSize(account);
          return size;
        },
      });

      export const IgnoredLens = lens({
        ignored(token: address): bool {
          staticcall(token, "0x", { gas: 10_000 });
          return codeSize(token) > 0n;
        },
      });
    `,
    lenses: {
      TimestampLens: {
        solidity: `
          contract TimestampLens {
              function timestamp() external view returns (uint256) {
                  uint256 time = block.timestamp;
                  return time;
              }
          }
        `,
        calls: () => [{ functionName: "timestamp" }],
      },
      NumberLens: {
        solidity: `
          contract NumberLens {
              function number() external view returns (uint256) {
                  uint256 height = block.number;
                  return height;
              }
          }
        `,
        calls: () => [{ functionName: "number" }],
      },
      SpentLens: {
        solidity: `
          contract SpentLens {
              function spent() external view returns (uint256) {
                  uint256 before = gasleft();
                  return before - gasleft();
              }
          }
        `,
        calls: () => [{ functionName: "spent" }],
      },
      HashLens: {
        solidity: `
          contract HashLens {
              function hash(address token, uint256 amount) external view returns (bytes32) {
                  bytes memory data = abi.encode(token, amount);
                  bytes32 id = keccak256(data);
                  return id;
              }
          }
        `,
        calls: () => [{ functionName: "hash", args: [HOLDER, 42n] }],
      },
      RoundTripLens: {
        solidity: `
          contract RoundTripLens {
              function roundTrip(uint256 x) external view returns (uint256) {
                  uint256 y = abi.decode(abi.encode(x), (uint256));
                  return y;
              }
          }
        `,
        calls: () => [{ functionName: "roundTrip", args: [42n] }],
      },
      PointLens: {
        solidity: `
          struct Point {
              uint128 x;
              uint128 y;
          }

          contract PointLens {
              function point(bytes calldata data) external view returns (Point memory) {
                  Point memory p = abi.decode(data, (Point));
                  return p;
              }
          }
        `,
        calls: () => [
          { functionName: "point", args: [encodeAbiParameters(parseAbiParameters("uint128, uint128"), [3n, 4n])] },
        ],
      },
      ListLens: {
        solidity: `
          contract ListLens {
              function list(bytes calldata data) external view returns (uint256[] memory) {
                  uint256[] memory xs = abi.decode(data, (uint256[]));
                  return xs;
              }
          }
        `,
        calls: () => [
          { functionName: "list", args: [encodeAbiParameters(parseAbiParameters("uint256[]"), [[1n, 2n, 3n]])] },
        ],
      },
      PairLens: {
        solidity: `
          contract PairLens {
              function pair(bytes calldata data) external view returns (uint256, address) {
                  return abi.decode(data, (uint256, address));
              }
          }
        `,
        calls: () => [
          { functionName: "pair", args: [encodeAbiParameters(parseAbiParameters("uint256, address"), [7n, HOLDER])] },
          // Data too short to decode reverts, as abi.decode does.
          { functionName: "pair", args: ["0x1234"] },
        ],
      },
      TokenOfLens: {
        solidity: `
          ${ITOKEN_BALANCE}
          contract TokenOfLens {
              function tokenOf(bytes calldata data) external view returns (address) {
                  IToken token = abi.decode(data, (IToken));
                  return address(token);
              }
          }
        `,
        calls: ({ token }) => [
          { functionName: "tokenOf", args: [encodeAbiParameters(parseAbiParameters("address"), [token])] },
        ],
      },
      ProbeLens: {
        solidity: `
          ${ITOKEN_BALANCE}
          contract ProbeLens {
              function probe(address token, address holder) external view returns (bool, bytes memory) {
                  return token.staticcall(abi.encodeCall(IToken.balanceOf, (holder)));
              }
          }
        `,
        calls: ({ token, broken, empty }) => [
          { functionName: "probe", args: [token, HOLDER] },
          { functionName: "probe", args: [broken, HOLDER] },
          { functionName: "probe", args: [empty, HOLDER] },
        ],
      },
      ProbeCappedLens: {
        solidity: `
          ${ITOKEN_BALANCE}
          contract ProbeCappedLens {
              function probeCapped(address token, address holder, uint256 gas) external view returns (bool, bytes memory) {
                  return token.staticcall{gas: gas}(abi.encodeCall(IToken.balanceOf, (holder)));
              }
          }
        `,
        calls: ({ token }) => [
          { functionName: "probeCapped", args: [token, HOLDER, 100_000n] },
          { functionName: "probeCapped", args: [token, HOLDER, 10n] },
        ],
      },
      SizeLens: {
        solidity: `
          contract SizeLens {
              function size(address account) external view returns (uint256) {
                  uint256 size = account.code.length;
                  return size;
              }
          }
        `,
        calls: ({ token, empty }) => [
          { functionName: "size", args: [token] },
          { functionName: "size", args: [empty] },
        ],
      },
      IgnoredLens: {
        solidity: `
          contract IgnoredLens {
              function ignored(address token) external view returns (bool) {
                  token.staticcall{gas: 10000}(hex"");
                  return token.code.length > 0;
              }
          }
        `,
        calls: ({ token }) => [{ functionName: "ignored", args: [token] }],
      },
    },
  },

  "several locals declared from one call": {
    ts: `
      import {
        abi, address, bool, bytes, iface, lens, library, pure, staticcall, Struct, uint64, uint256, view,
      } from "@morpho-org/viem-dlc/solidity";

      const IToken = iface({ balanceOf: view(address).returns(uint256) });
      const IFeed = iface({ latest: view(address).returns(uint256, uint64) });

      const Division = library("Division", { divRem: pure(uint256, uint256).returns(uint256, uint256) }).implementation({
        divRem: (a, b) => [a / b, a % b],
      });

      class Reading extends Struct({ ok: bool, balance: uint256, price: uint256, updatedAt: uint64 }) {}

      export const ProbeLens = lens({
        probe(token: address, holder: address): [bool, uint256] {
          const [ok, data] = staticcall(token, IToken.balanceOf.encode(holder));
          if (!ok) return [false, 0n];
          return [true, abi.decode(data, [uint256])];
        },
      });

      export const LatestLens = lens({
        latest(feed: address, token: address): [uint256, uint64] {
          const [price, updatedAt] = IFeed(feed).latest(token);
          return [price, updatedAt];
        },
      });

      export const AgeLens = lens({
        age(feed: address, token: address, at: uint64): uint64 {
          const [, updatedAt] = IFeed(feed).latest(token);
          return at - updatedAt;
        },
      });

      export const DecodedLens = lens({
        decoded(data: bytes): [address, uint256] {
          const [amount, owner] = abi.decode(data, [uint256, address]);
          return [owner, amount];
        },
      });

      export const divMod = lens({
        divMod(a: uint256, b: uint256): [uint256, uint256] {
          const [quotient, remainder] = Division.divRem(a, b);
          return [quotient, remainder];
        },
      });

      export const AgainLens = lens({
        again(a: uint256, b: uint256): uint256 {
          const [quotient, remainder] = divMod(a, b);
          return quotient + remainder;
        },
      });

      export const ReadLens = lens({
        read(token: address, feed: address, holder: address): Reading {
          const o = new Reading();
          const [ok, data] = staticcall(token, IToken.balanceOf.encode(holder), { gas: 50_000 });
          o.ok = ok;
          if (ok) o.balance = abi.decode(data, [uint256]);
          [o.price, o.updatedAt] = IFeed(feed).latest(token);
          return o;
        },
      });
    `,
    lenses: {
      ProbeLens: {
        solidity: `
          ${ITOKEN_BALANCE}
          contract ProbeLens {
              function probe(address token, address holder) external view returns (bool, uint256) {
                  (bool ok, bytes memory data) = token.staticcall(abi.encodeCall(IToken.balanceOf, (holder)));
                  if (!ok) return (false, 0);
                  return (true, abi.decode(data, (uint256)));
              }
          }
        `,
        calls: ({ token, broken, empty }) => [
          { functionName: "probe", args: [token, HOLDER] },
          { functionName: "probe", args: [broken, HOLDER] },
          // A call to an account with no code succeeds with no data, and decoding nothing reverts.
          { functionName: "probe", args: [empty, HOLDER] },
        ],
      },
      LatestLens: {
        solidity: `
          ${IFEED_LATEST}
          contract LatestLens {
              function latest(address feed, address token) external view returns (uint256, uint64) {
                  (uint256 price, uint64 updatedAt) = IFeed(feed).latest(token);
                  return (price, updatedAt);
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "latest", args: [feed, token] },
          { functionName: "latest", args: [broken, token] },
        ],
      },
      AgeLens: {
        solidity: `
          ${IFEED_LATEST}
          contract AgeLens {
              function age(address feed, address token, uint64 at) external view returns (uint64) {
                  (, uint64 updatedAt) = IFeed(feed).latest(token);
                  return at - updatedAt;
              }
          }
        `,
        calls: ({ token, feed }) => [
          { functionName: "age", args: [feed, token, 1_700_000_100n] },
          { functionName: "age", args: [feed, token, 5n] },
        ],
      },
      DecodedLens: {
        solidity: `
          contract DecodedLens {
              function decoded(bytes calldata data) external view returns (address, uint256) {
                  (uint256 amount, address owner) = abi.decode(data, (uint256, address));
                  return (owner, amount);
              }
          }
        `,
        calls: () => [
          {
            functionName: "decoded",
            args: [encodeAbiParameters(parseAbiParameters("uint256, address"), [7n, HOLDER])],
          },
          { functionName: "decoded", args: ["0x1234"] },
        ],
      },
      divModLens: {
        solidity: `
          ${DIVISION}
          contract divModLens {
              function divMod(uint256 a, uint256 b) external view returns (uint256, uint256) {
                  (uint256 quotient, uint256 remainder) = Division.divRem(a, b);
                  return (quotient, remainder);
              }
          }
        `,
        calls: () => [
          { functionName: "divMod", args: [17n, 5n] },
          { functionName: "divMod", args: [1n, 0n] },
        ],
      },
      AgainLens: {
        solidity: `
          ${DIVISION}
          contract AgainLens {
              function again(uint256 a, uint256 b) external view returns (uint256) {
                  (uint256 quotient, uint256 remainder) = divMod(a, b);
                  return quotient + remainder;
              }

              function divMod(uint256 a, uint256 b) internal view returns (uint256, uint256) {
                  (uint256 quotient, uint256 remainder) = Division.divRem(a, b);
                  return (quotient, remainder);
              }
          }
        `,
        calls: () => [
          { functionName: "again", args: [17n, 5n] },
          { functionName: "again", args: [1n, 0n] },
        ],
      },
      ReadLens: {
        solidity: `
          struct Reading {
              bool ok;
              uint256 balance;
              uint256 price;
              uint64 updatedAt;
          }
          ${ITOKEN_BALANCE}
          ${IFEED_LATEST}
          contract ReadLens {
              function read(address token, address feed, address holder) external view returns (Reading memory) {
                  Reading memory o;
                  (bool ok, bytes memory data) = token.staticcall{gas: 50000}(abi.encodeCall(IToken.balanceOf, (holder)));
                  o.ok = ok;
                  if (ok) o.balance = abi.decode(data, (uint256));
                  (o.price, o.updatedAt) = IFeed(feed).latest(token);
                  return o;
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "read", args: [token, feed, HOLDER] },
          { functionName: "read", args: [broken, feed, HOLDER] },
          { functionName: "read", args: [token, broken, HOLDER] },
        ],
      },
    },
  },
  "a catch block with locals of its own": {
    ts: `
      import { address, iface, lens, uint256, view } from "@morpho-org/viem-dlc/solidity";

      const IFeed = iface({ price: view(address).returns(uint256) });

      export const CatchLens = lens({
        priceOr(feedAddress: address, token: address, otherwise: uint256): uint256 {
          const feed = IFeed(feedAddress);
          let price = 0n;
          try {
            price = feed.price(token);
          } catch {
            const doubled = uint256(otherwise * 2n);
            const other = uint256(doubled + 1n);
            price = other;
          }
          const other = uint256(price + 1n);
          return other;
        },
      });
    `,
    lenses: {
      CatchLens: {
        solidity: `
          interface IFeed {
              function price(address) external view returns (uint256);
          }

          contract CatchLens {
              function priceOr(address feedAddress, address token, uint256 otherwise) external view returns (uint256) {
                  IFeed feed = IFeed(feedAddress);
                  uint256 price = 0;
                  try feed.price(token) returns (uint256 r) {
                      price = r;
                  } catch {
                      uint256 doubled = uint256(otherwise * 2);
                      uint256 other = uint256(doubled + 1);
                      price = other;
                  }
                  uint256 other = uint256(price + 1);
                  return other;
              }
          }
        `,
        calls: ({ token, feed, broken }) => [
          { functionName: "priceOr", args: [feed, token, 9n] },
          { functionName: "priceOr", args: [broken, token, 9n] },
        ],
      },
    },
  },
} satisfies Record<string, ExternalFixture>;

describe("fixture pairs: the outside world", () => {
  describe("the printed Solidity is the handwritten Solidity", () => {
    for (const [name, fixture] of Object.entries(fixtures))
      it(name, async () => {
        for (const [lens, { solidity }] of Object.entries(fixture.lenses))
          expectSameAst(await compilePair({ ts: fixture.ts, lens, solidity }));
      });
  });

  describe.skipIf(!requireAnvil())("both execute to the same bytes", () => {
    let evm: Evm;
    let mocks: Mocks;
    beforeAll(async () => {
      evm = await startAnvil();
      mocks = await deployMocks(evm);
    });
    afterAll(() => evm?.stop());

    /** The lenses of a fixture (all of them, or those named) on their calls, and each outcome by its call. */
    const run = async (name: keyof typeof fixtures, only?: readonly string[]) => {
      const fixture: ExternalFixture = fixtures[name];
      const outcomes = new Map<string, CallOutcome | undefined>();
      for (const [lens, { solidity, calls }] of Object.entries(fixture.lenses)) {
        if (only && !only.includes(lens)) continue;
        const called = calls(mocks);
        const results = await expectSameExecution(evm, await compilePair({ ts: fixture.ts, lens, solidity }), called);
        for (const [index, call] of called.entries())
          outcomes.set(`${call.functionName}(${(call.args ?? []).join(", ")})`, results[index]);
      }
      return outcomes;
    };

    it("an interface, handles, and calls through them", async () => {
      const outcomes = await run("an interface, handles, and calls through them");
      const { token, feed, broken, empty } = mocks;
      expect(outcomes.get(`read(${token}, ${feed}, ${HOLDER})`)?.status).toBe("success");
      // A function that returns nothing still reverts the lens when it reverts.
      expect(outcomes.get(`read(${token}, ${feed}, ${zeroAddress})`)?.data.slice(0, 10)).toBe("0x08c379a0");
      // Error("broken") from the callee, and nothing from an account with no code.
      expect(outcomes.get(`read(${broken}, ${feed}, ${HOLDER})`)?.data.slice(0, 10)).toBe("0x08c379a0");
      expect(outcomes.get(`read(${empty}, ${feed}, ${HOLDER})`)).toEqual({ status: "revert", data: "0x" });
      // The callee saw at most the gas the handle was made with.
      const capped = BigInt(outcomes.get(`capped(${feed}, 30000)`)?.data ?? 0);
      expect(capped).toBeGreaterThan(70_000n);
      expect(capped).toBeLessThan(80_000n);
    });

    it("a selector and an encoded call", async () => {
      const outcomes = await run("a selector and an encoded call");
      expect(outcomes.get("balanceOfSelector()")?.data.slice(0, 10)).toBe(toFunctionSelector("balanceOf(address)"));
      expect(BigInt(outcomes.get(`isAllowance(${toFunctionSelector("allowance(address,address)")})`)?.data ?? 0)).toBe(
        1n,
      );
      expect(BigInt(outcomes.get(`isAllowance(${toFunctionSelector("balanceOf(address)")})`)?.data ?? 1)).toBe(0n);
    });

    it("libraries, called from an entry point, a helper and each other", async () => {
      const outcomes = await run("libraries, called from an entry point, a helper and each other");
      expect(BigInt(outcomes.get(`compound(${1000n * WAD}, ${WAD / 10n})`)?.data ?? 0)).toBe(1210n * WAD);
      expect(outcomes.get(`ratio(${WAD}, 0)`)?.data.slice(0, 10)).toBe("0x08c379a0");
      expect(outcomes.get(`halfSquare(${2n ** 200n})`)?.data.slice(0, 10)).toBe("0x4e487b71");
    });

    it("an external call to the lens itself", async () => {
      const outcomes = await run("an external call to the lens itself");
      expect(BigInt(outcomes.get("twice(5)")?.data ?? 0)).toBe(30n);
      expect(outcomes.get("twice(0)")?.data.slice(0, 10)).toBe("0x08c379a0");
    });

    it("try and catch, around one external call", async () => {
      const outcomes = await run("try and catch, around one external call");
      const { token, feed, broken } = mocks;
      expect(outcomes.get(`priceOr(${feed}, ${token}, 9)`)?.data).not.toEqual(
        outcomes.get(`priceOr(${broken}, ${token}, 9)`)?.data,
      );
      expect(BigInt(outcomes.get(`priceOr(${broken}, ${token}, 9)`)?.data ?? 0)).toBe(9n);
      expect(BigInt(outcomes.get("checked(3)")?.data ?? 0)).toBe(1n);
      expect(BigInt(outcomes.get("checked(30)")?.data ?? 1)).toBe(0n);
      // The lens a try calls returns its value into the caller, and the same function is called internally after.
      expect(BigInt(outcomes.get("clamped(3)")?.data ?? 0)).toBe(3n);
      expect(BigInt(outcomes.get("clamped(30)")?.data ?? 0)).toBe(9n);
      expect(BigInt(outcomes.get("check(3)")?.data ?? 0)).toBe(3n);
      expect(outcomes.get("check(30)")?.data.slice(0, 10)).toBe("0x08c379a0");
      expect(BigInt(outcomes.get(`bounded(${feed}, 30000)`)?.data ?? 0)).toBe(7n);
    });

    it("the built-ins a body can name", async () => {
      const outcomes = await run("the built-ins a body can name");
      const { token, broken, empty } = mocks;
      // A call is run on the latest block. Each lens deploys blocks of its own, so the lens that reads the block
      // is run again, alone, and the block is read right after it.
      for (const [lens, call, field] of [
        ["NumberLens", "number()", "number"],
        ["TimestampLens", "timestamp()", "timestamp"],
      ] as const) {
        const read = await run("the built-ins a body can name", [lens]);
        const block = await evm.client.getBlock();
        expect(BigInt(read.get(call)?.data ?? 0)).toBe(block[field]);
      }
      expect(BigInt(outcomes.get("spent()")?.data ?? 0)).toBeGreaterThan(0n);
      expect(outcomes.get(`hash(${HOLDER}, 42)`)?.data).toBe(
        keccak256(encodeAbiParameters(parseAbiParameters("address, uint256"), [HOLDER, 42n])),
      );
      expect(outcomes.get("pair(0x1234)")?.status).toBe("revert");
      const flag = (key: string) => BigInt((outcomes.get(key)?.data ?? "0x").slice(0, 66));
      expect(flag(`probe(${token}, ${HOLDER})`)).toBe(1n);
      expect(flag(`probe(${broken}, ${HOLDER})`)).toBe(0n);
      // A low-level call to an account with no code succeeds with no data.
      expect(flag(`probe(${empty}, ${HOLDER})`)).toBe(1n);
      expect(flag(`probeCapped(${token}, ${HOLDER}, 100000)`)).toBe(1n);
      expect(flag(`probeCapped(${token}, ${HOLDER}, 10)`)).toBe(0n);
      expect(BigInt(outcomes.get(`size(${token})`)?.data ?? 0)).toBeGreaterThan(0n);
      expect(BigInt(outcomes.get(`size(${empty})`)?.data ?? 1)).toBe(0n);
    });

    it("several locals declared from one call", async () => {
      const outcomes = await run("several locals declared from one call");
      const { token, feed, broken, empty } = mocks;
      const words = (key: string) =>
        (outcomes.get(key)?.data ?? "0x")
          .slice(2)
          .match(/.{64}/g)
          ?.map((word) => BigInt(`0x${word}`));
      const balance = BigInt(HOLDER) % 1000n;
      const price = (BigInt(token) % 1_000_000n) + 1n;
      expect(words(`probe(${token}, ${HOLDER})`)).toEqual([1n, balance]);
      expect(words(`probe(${broken}, ${HOLDER})`)).toEqual([0n, 0n]);
      expect(outcomes.get(`probe(${empty}, ${HOLDER})`)?.status).toBe("revert");
      expect(words(`latest(${feed}, ${token})`)).toEqual([price, 1_700_000_000n]);
      expect(outcomes.get(`latest(${broken}, ${token})`)?.data.slice(0, 10)).toBe("0x08c379a0");
      expect(words(`age(${feed}, ${token}, 1700000100)`)).toEqual([100n]);
      expect(outcomes.get(`age(${feed}, ${token}, 5)`)?.data.slice(0, 10)).toBe("0x4e487b71");
      expect(outcomes.get("decoded(0x1234)")?.status).toBe("revert");
      expect(words("divMod(17, 5)")).toEqual([3n, 2n]);
      expect(outcomes.get("divMod(1, 0)")?.data.slice(0, 10)).toBe("0x4e487b71");
      expect(words("again(17, 5)")).toEqual([5n]);
      expect(outcomes.get("again(1, 0)")?.data.slice(0, 10)).toBe("0x4e487b71");
      expect(words(`read(${token}, ${feed}, ${HOLDER})`)).toEqual([1n, balance, price, 1_700_000_000n]);
      expect(words(`read(${broken}, ${feed}, ${HOLDER})`)).toEqual([
        0n,
        0n,
        (BigInt(broken) % 1_000_000n) + 1n,
        1_700_000_000n,
      ]);
      expect(outcomes.get(`read(${token}, ${broken}, ${HOLDER})`)?.status).toBe("revert");
    });

    it("a catch block with locals of its own", async () => {
      const outcomes = await run("a catch block with locals of its own");
      const { token, feed, broken } = mocks;
      expect(BigInt(outcomes.get(`priceOr(${feed}, ${token}, 9)`)?.data ?? 0)).toBe((BigInt(token) % 1_000_000n) + 2n);
      expect(BigInt(outcomes.get(`priceOr(${broken}, ${token}, 9)`)?.data ?? 0)).toBe(20n);
    });
  });
});

describe("what the transform prints for the outside world", () => {
  it("is the declared order: structs, interfaces, libraries, then the contract", async () => {
    const built = await buildSnippet(`
      import { address, iface, lens, library, pure, Struct, uint256, view } from "@morpho-org/viem-dlc/solidity";
      const Math = library("Math", { double: pure(uint256).returns(uint256) }).implementation({ double: (x) => x * 2n });
      const IFeed = iface({ price: view(address).returns(uint256) });
      class Quote extends Struct({ price: uint256 }) {}
      export const Lens = lens({
        quote(feed: address, token: address): Quote {
          const o = new Quote();
          o.price = Math.double(IFeed(feed).price(token));
          return o;
        },
      });
    `);
    const solidity = built.lenses[0]?.printed.solidity ?? "";
    const order = ["struct Quote", "interface IFeed", "library Math", "contract Lens"].map((text) =>
      solidity.indexOf(text),
    );
    expect(order.every((offset) => offset >= 0)).toBe(true);
    expect(order).toEqual([...order].sort((a, b) => a - b));
  });

  it("is the name a library and an interface were given, wherever they are imported from", async () => {
    const built = await buildSnippet({
      "lens.ts": `
        import { address, lens, uint256 } from "@morpho-org/viem-dlc/solidity";
        import * as shared from "./shared.js";
        import { Fixed as F } from "./shared.js";

        export const Lens = lens({
          f(feed: address, token: address): uint256 {
            return F.double(shared.IFeed(feed, { gas: 50_000 }).price(token)) + shared.Fixed.double(1n);
          },
        });
      `,
      "shared.ts": `
        import { address, iface, library, pure, uint256, view } from "@morpho-org/viem-dlc/solidity";
        export const IFeed = iface({ price: view(address).returns(uint256) });
        export const Fixed = library("FixedPoint", { double: pure(uint256).returns(uint256) }).implementation({
          double: (x) => x * 2n,
        });
      `,
    });
    const solidity = built.lenses[0]?.printed.solidity ?? "";
    expect(solidity).toContain("library FixedPoint {");
    expect(solidity).toContain(
      "return FixedPoint.double(IFeed(feed).price{gas: 50000}(token)) + FixedPoint.double(1);",
    );
  });

  it("is the built-ins' own names when the package is imported as a namespace", async () => {
    const built = await buildSnippet(`
      import * as sol from "@morpho-org/viem-dlc/solidity";
      export const Lens = sol.lens({
        f(account: sol.address): sol.bytes32 {
          const time = sol.block.timestamp;
          const size = sol.codeSize(account);
          return sol.keccak256(sol.abi.encode(time, size, sol.gasleft()));
        },
      });
    `);
    const solidity = built.lenses[0]?.printed.solidity ?? "";
    expect(solidity).toContain("uint256 time = block.timestamp;");
    expect(solidity).toContain("uint256 size = account.code.length;");
    expect(solidity).toContain("return keccak256(abi.encode(time, size, gasleft()));");
  });
});
