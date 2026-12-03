/**
 * What a declaration is given: every argument and every key is read, or is refused where it is written.
 * An argument past the ones a builder takes, or a key written a second time, would otherwise be dropped
 * without a word, and the Solidity would be compiled from part of what the TypeScript says.
 */
import { describe, it } from "vitest";

import { expectRejection, positionIn } from "./helpers/harness.js";

const PACKAGE = "@morpho-org/viem-dlc/solidity";
const IMPORTS = `import { address, bool, iface, immutable, internal, lens, library, pure, Struct, uint256, view } from "${PACKAGE}";`;
/** A module with this module-level code, and a lens of these arguments: its captures, if any, and its method. */
const lens = (declaration: string, args: string) => `${IMPORTS}\n${declaration}\nexport const Lens = lens(${args});\n`;

/** [what is refused, the module, the message, where the error points] */
type Case = readonly [name: string, code: string, message: string, at: string];

const refuses = (cases: readonly Case[]) => {
  for (const [name, code, message, at] of cases)
    it(`refuses ${name}`, async () => {
      await expectRejection(code, { message, ...positionIn(code, at), source: "transform" });
    });
};

describe("an argument a builder does not take", () => {
  refuses([
    [
      "a third argument of internal",
      lens("const four = internal(pure().returns(uint256), () => 4n, 111);", "{ read(): uint256 { return four(); } }"),
      "internal(…) takes 2 arguments, and this is one more",
      "111",
    ],
    [
      "a third argument of lens",
      lens("", "{}, { read(): uint256 { return 1n; } }, 222"),
      "lens(…) takes 2 arguments, and this is one more",
      "222",
    ],
    [
      "a third argument of library",
      lens(
        'const Maths = library("Maths", { four: pure().returns(uint256) }, 444).implementation({ four: () => 4n });',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      "library(…) takes 2 arguments, and this is one more",
      "444",
    ],
    [
      "a second argument of a library's implementation",
      lens(
        'const Maths = library("Maths", { four: pure().returns(uint256) }).implementation({ four: () => 4n }, 555);',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      ".implementation(…) takes 1 argument, and this is one more",
      "555",
    ],
    [
      "a second argument of iface",
      lens(
        "const Feed = iface({ price: view().returns(uint256) }, 666);",
        "{ read(feed: address): uint256 { return Feed(feed).price(); } }",
      ),
      "iface(…) takes 1 argument, and this is one more",
      "666",
    ],
    [
      "a second argument of immutable",
      lens("const SCALE = immutable(uint256, 777);", "{ scale: SCALE }, { read(): uint256 { return SCALE; } }"),
      "immutable(…) takes 1 argument, and this is one more",
      "777",
    ],
    [
      "a second argument of Struct",
      lens(
        "class Pair extends Struct({ left: uint256 }, 888) {}",
        "{ read(pair: Pair): uint256 { return pair.left; } }",
      ),
      "Struct(…) takes 1 argument, and this is one more",
      "888",
    ],
  ]);
});

describe("a key of a library that is not plain", () => {
  refuses([
    [
      "a getter in a library's implementation",
      lens(
        'const Maths = library("Maths", { four: pure().returns(uint256) }).implementation({ get four() { return () => 4n; } });',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      "the implementation of library Maths can only have plain functions under plain keys",
      "get four()",
    ],
    [
      "a method in a library's declaration",
      lens(
        'const Maths = library("Maths", { four() { return pure().returns(uint256); } }).implementation({ four: () => 4n });',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      "the declaration of library Maths can only have signatures under plain keys",
      "four() { return pure()",
    ],
  ]);
});

describe("a key written twice", () => {
  refuses([
    [
      "two implementations of one entry point",
      lens("", "{\n  read(): uint256 { return 11n; },\n  read(): uint256 { return 22n; },\n}"),
      "a lens has exactly one method, written as a method: const name = lens({ method(x: uint256): uint256 { … } })",
      "read(): uint256 { return 22n; }",
    ],
    [
      "two implementations of one library function",
      lens(
        'const Maths = library("Maths", { four: pure().returns(uint256) }).implementation({ four: () => 4n, "four": () => 5n });',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      '"four" is written twice in the implementation of library Maths',
      '"four": () => 5n',
    ],
    [
      "two signatures of one library function",
      lens(
        'const Maths = library("Maths", { four: pure().returns(uint256), four: view().returns(uint256) }).implementation({ four: () => 4n });',
        "{ read(): uint256 { return Maths.four(); } }",
      ),
      '"four" is written twice in the declaration of library Maths',
      "four: view()",
    ],
    [
      "two fields of one name in a struct",
      lens(
        "class Pair extends Struct({ left: uint256, left: bool }) {}",
        "{ read(pair: Pair): uint256 { return pair.left; } }",
      ),
      '"left" is written twice in the fields of a struct',
      "left: bool",
    ],
    [
      "two functions of one name in an interface",
      lens(
        "const Feed = iface({ price: view().returns(uint256), price: pure().returns(uint256) });",
        "{ read(feed: address): uint256 { return Feed(feed).price(); } }",
      ),
      '"price" is written twice in the functions of an interface',
      "price: pure()",
    ],
    [
      "two immutables under one key",
      lens(
        "const SCALE = immutable(uint256);\nconst OTHER = immutable(uint256);",
        "{ scale: SCALE, scale: OTHER }, { read(): uint256 { return SCALE + OTHER; } }",
      ),
      '"scale" is written twice in the captures of a lens',
      "scale: OTHER",
    ],
  ]);
});
