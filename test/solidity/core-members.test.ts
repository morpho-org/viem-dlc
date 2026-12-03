/**
 * The members a lens reads and calls. A member is a field its struct declares, the length of an array,
 * or a row of the tables: block.timestamp, block.number, I.f.selector. A call through a member is to a
 * function of a handle, a library, or abi. Any other member is refused before solc sees it, so a
 * native member of a Solidity type, such as the balance of an address, has no form in a lens.
 */
import { describe, it } from "vitest";

import { describePairs, type ExecutedPair } from "./helpers/core.js";
import { expectRejection, positionIn } from "./helpers/harness.js";

const HEAD = `import {
  address, array, block, bool, bytes, bytes4, iface, internal, lens, pure, string, Struct, uint256, view,
} from "@morpho-org/viem-dlc/solidity";

const IFeed = iface({ price: view().returns(uint256) });
class Pair extends Struct({ low: uint256, high: uint256 }) {}
class Book extends Struct({ pairs: [Pair], best: Pair, feed: IFeed, owner: address }) {}
`;

const OWNER = "0x52908400098527886E0F7030069857D2E4169EE7";
const FEED = "0x8617E340B3D01FA5F11F306F4090FD50E238070D";
const book = {
  pairs: [
    { low: 1n, high: 2n },
    { low: 3n, high: 4n },
  ],
  best: { low: 5n, high: 6n },
  feed: FEED,
  owner: OWNER,
};

const MEMBERS = `${HEAD}
      const first = internal(pure(Book).returns(Pair), (book) => book.pairs[0]!);

      export const FieldsLens = lens({
        fields(book: Book): [uint256, uint256, address] {
          return [book.best.low, book.pairs[1]!.high, book.owner];
        },
      });

      export const LengthsLens = lens({
        lengths(book: Book, xs: array<uint256>): [uint256, uint256] {
          return [book.pairs.length, xs.length];
        },
      });

      // A member of what a call returns, whose type the call declares.
      export const ThroughCallsLens = lens({
        throughCalls(book: Book): [uint256, uint256] {
          return [first(book).low, new Pair({ low: 1n, high: 2n }).high + array(uint256, 3n).length];
        },
      });

      export const WrittenLens = lens({
        written(book: Book): Book {
          const out = new Book();
          out.best.low = book.best.high;
          out.owner = book.owner;
          return out;
        },
      });

      export const ClockLens = lens({
        clock(): bool {
          return block.timestamp >= block.number;
        },
      });

      export const SelectorLens = lens({
        selector(): bytes4 {
          return IFeed.price.selector;
        },
      });
    `;

const STRUCTS = `
      struct Pair {
          uint256 low;
          uint256 high;
      }

      struct Book {
          Pair[] pairs;
          Pair best;
          IFeed feed;
          address owner;
      }

      interface IFeed {
          function price() external view returns (uint256);
      }
`;

const pairs: Record<string, ExecutedPair> = {
  "fields, lengths, block members and a selector: fields": {
    ts: MEMBERS,
    lens: "FieldsLens",
    solidity: `${STRUCTS}
      contract FieldsLens {
          function fields(Book calldata book) external view returns (uint256, uint256, address) {
              return (book.best.low, book.pairs[1].high, book.owner);
          }
      }
    `,
    calls: [
      { functionName: "fields", args: [book] },
      { functionName: "fields", args: [{ ...book, pairs: [] }], reverts: true },
    ],
  },
  "fields, lengths, block members and a selector: lengths": {
    ts: MEMBERS,
    lens: "LengthsLens",
    solidity: `${STRUCTS}
      contract LengthsLens {
          function lengths(Book calldata book, uint256[] calldata xs) external view returns (uint256, uint256) {
              return (book.pairs.length, xs.length);
          }
      }
    `,
    calls: [{ functionName: "lengths", args: [book, [7n, 8n, 9n]] }],
  },
  "fields, lengths, block members and a selector: throughCalls": {
    ts: MEMBERS,
    lens: "ThroughCallsLens",
    solidity: `${STRUCTS}
      contract ThroughCallsLens {
          function throughCalls(Book calldata book) external view returns (uint256, uint256) {
              return (first(book).low, Pair({low: 1, high: 2}).high + new uint256[](3).length);
          }

          function first(Book memory book) internal pure returns (Pair memory) {
              return book.pairs[0];
          }
      }
    `,
    calls: [{ functionName: "throughCalls", args: [book] }],
  },
  "fields, lengths, block members and a selector: written": {
    ts: MEMBERS,
    lens: "WrittenLens",
    solidity: `${STRUCTS}
      contract WrittenLens {
          function written(Book calldata book) external view returns (Book memory) {
              Book memory out;
              out.best.low = book.best.high;
              out.owner = book.owner;
              return out;
          }
      }
    `,
    calls: [{ functionName: "written", args: [book] }],
  },
  "fields, lengths, block members and a selector: clock": {
    ts: MEMBERS,
    lens: "ClockLens",
    solidity: `
      contract ClockLens {
          function clock() external view returns (bool) {
              return block.timestamp >= block.number;
          }
      }
    `,
    calls: [{ functionName: "clock" }],
  },
  "fields, lengths, block members and a selector: selector": {
    ts: MEMBERS,
    lens: "SelectorLens",
    solidity: `
      interface IFeed {
          function price() external view returns (uint256);
      }

      contract SelectorLens {
          function selector() external view returns (bytes4) {
              return IFeed.price.selector;
          }
      }
    `,
    calls: [{ functionName: "selector" }],
  },
};

describePairs("members", pairs);

describe("members: rejections", () => {
  /** A lens whose entry point `f(a, xs, data, book, text)` has this body. */
  const lens = (body: string) => `${HEAD}
export const Lens = lens({
  f(a: address, xs: array<uint256>, data: bytes, book: Book, text: string): uint256 {
    ${body}
  },
});
`;
  const MEMBER = "is not a member a lens can read";
  const CALL = "is not a call a lens can make";
  const UNDECLARED =
    "off an expression whose type no declaration gives. A member needs a receiver with a declared type: a parameter, a local, a field, an element of an array, or what a call returns";
  const CONDITIONAL = "The type of a conditional is not worked out: take the member in each branch, as in";
  const refuses = async (body: string, message: string, at: string) => {
    const code = lens(body);
    await expectRejection(code, { message, ...positionIn(code, at), source: "transform" });
  };

  it("the balance of an address", async () => {
    await refuses("return a.balance;", `"balance" ${MEMBER}`, "a.balance");
  });

  it("the code of an address, and a member of it", async () => {
    await refuses("return a.code;", `"code" ${MEMBER}`, "a.code");
    await refuses("return a.code.length;", `"code" ${MEMBER}`, "a.code.length");
  });

  it("a member of a conversion", async () => {
    await refuses("return address(book.feed).balance;", `"balance" ${MEMBER}`, "address(book.feed).balance");
  });

  it("the length of bytes and of a string, which are not arrays to a lens", async () => {
    await refuses("return data.length;", `"length" ${MEMBER}`, "data.length");
    await refuses("return text.length;", `"length" ${MEMBER}`, "text.length");
  });

  it("a member of an array other than its length", async () => {
    await refuses("return xs.size;", `"size" ${MEMBER}`, "xs.size");
  });

  it("a field its struct does not declare", async () => {
    await refuses("return book.missing;", 'struct Book has no field "missing"', "book.missing");
    await refuses("return book.best.middle;", 'struct Pair has no field "middle"', "book.best.middle");
  });

  it("a function of a handle that is not called", async () => {
    await refuses("return book.feed.price;", `"price" ${MEMBER}`, "book.feed.price");
  });

  it("a field read off a conditional, whose type no declaration gives", async () => {
    await refuses(
      "return (xs.length > 0n ? book.best : book.best).low;",
      `"low" is read ${UNDECLARED}. ${CONDITIONAL} c ? a.low : b.low`,
      "(xs.length",
    );
  });

  it("the length of an array read off a conditional", async () => {
    await refuses(
      "return (xs.length > 0n ? xs : xs).length;",
      `"length" is read ${UNDECLARED}. ${CONDITIONAL} c ? a.length : b.length`,
      "(xs.length > 0n ? xs",
    );
  });

  it("a member read off arithmetic", async () => {
    await refuses("return (xs.length + 1n).low;", `"low" is read ${UNDECLARED}`, "(xs.length");
  });

  it("a member that is assigned", async () => {
    await refuses("a.balance = 1n;\n    return 0n;", `"balance" ${MEMBER}`, "a.balance");
    await refuses("book.missing = 1n;\n    return 0n;", 'struct Book has no field "missing"', "book.missing");
  });

  it("a call of a native member of an address", async () => {
    await refuses("a.call(data);\n    return 0n;", `.call(…) ${CALL}`, "a.call(data)");
    await refuses("a.staticcall(data);\n    return 0n;", `.staticcall(…) ${CALL}`, "a.staticcall(data)");
  });

  it("a call of a member of an array, of a struct and of an integer", async () => {
    await refuses("xs.push(1n);\n    return 0n;", `.push(…) ${CALL}`, "xs.push(1n)");
    await refuses("return book.best.low.toString();", `.toString(…) ${CALL}`, "book.best.low.toString()");
    await refuses("return book.owner.price();", `.price(…) ${CALL}`, "book.owner.price()");
  });

  it("a call through a conditional, whose type no declaration gives", async () => {
    await refuses(
      "return (xs.length > 0n ? book.feed : book.feed).price();",
      `.price(…) is called ${UNDECLARED}. ${CONDITIONAL} c ? a.price(…) : b.price(…)`,
      "(xs.length",
    );
  });
});
