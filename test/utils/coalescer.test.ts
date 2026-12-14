import { afterEach, describe, expect, it, vi } from "vitest";

import { type CoalescerOptions, createCoalescer } from "../../src/utils/coalescer.js";

type Held = { inputs: number[]; release: () => void; fail: (error: Error) => void };

/** A `run` that doubles its inputs, holding each batch until the test releases or fails it. */
function heldDoubling() {
  const batches: Held[] = [];
  const run = (inputs: number[]) =>
    new Promise<number[]>((resolve, reject) => {
      batches.push({ inputs, release: () => resolve(inputs.map((input) => input * 2)), fail: reject });
    });
  return { batches, run };
}

function coalescing(options?: CoalescerOptions) {
  const { coalesce } = createCoalescer(options);
  const { batches, run } = heldDoubling();
  return { batches, read: (inputs: number[], key = "key") => coalesce(key, inputs, run) };
}

/** Lets the microtasks queued so far run, which is when a batch with no `window` closes. */
const microtasks = () => Promise.resolve();

afterEach(() => {
  vi.useRealTimers();
});

describe("createCoalescer", () => {
  it("runs the calls of one tick as one batch and deals each its own outputs, in order", async () => {
    const { batches, read } = coalescing();

    const reads = [read([1, 2]), read([3]), read([2, 1, 2])];
    expect(batches).toEqual([]);
    await microtasks();

    expect(batches.map(({ inputs }) => inputs)).toEqual([[1, 2, 3, 2, 1, 2]]);
    batches[0]!.release();
    expect(await Promise.all(reads)).toEqual([[2, 4], [6], [4, 2, 4]]);
  });

  it("starts and settles a later batch while an earlier one at the same key is still running", async () => {
    const { batches, read } = coalescing();

    const first = read([1]);
    await microtasks();
    const second = read([1]);
    await microtasks();

    expect(batches).toHaveLength(2);
    batches[1]!.release();
    expect(await second).toEqual([2]);

    batches[0]!.release();
    expect(await first).toEqual([2]);
  });

  it("rejects every call of a failed batch with its error, once, and leaves the next batch alone", async () => {
    const { batches, read } = coalescing();
    const failure = new Error("upstream down");

    const failed = [read([1]), read([2, 3])];
    await microtasks();
    const later = read([1]);
    await microtasks();
    batches[0]!.fail(failure);

    expect(await Promise.allSettled(failed)).toEqual([
      { status: "rejected", reason: failure },
      { status: "rejected", reason: failure },
    ]);
    expect(batches).toHaveLength(2);
    batches[1]!.release();
    expect(await later).toEqual([2]);
  });

  it("rejects the batch when run throws or returns another number of outputs", async () => {
    const { coalesce } = createCoalescer();

    const thrown = coalesce<number, number>("thrown", [1], () => {
      throw new Error("threw before any promise");
    });
    const short = [coalesce("short", [1, 2], async () => [1]), coalesce("short", [3], async () => [1])];

    await expect(thrown).rejects.toThrow("threw before any promise");
    for (const read of short) await expect(read).rejects.toThrow("run returned 1 outputs for 3 inputs");
  });

  it("keeps keys apart, and coalescers apart", async () => {
    const one = coalescing();
    const other = coalescing();

    one.read([1], "a");
    one.read([2], "b");
    other.read([3], "a");
    await microtasks();

    expect(one.batches.map(({ inputs }) => inputs)).toEqual([[1], [2]]);
    expect(other.batches.map(({ inputs }) => inputs)).toEqual([[3]]);
  });

  it("answers no inputs with no outputs without running anything", async () => {
    const { batches, read } = coalescing();

    expect(await read([])).toEqual([]);
    await microtasks();

    expect(batches).toEqual([]);
  });

  describe("window", () => {
    it("omitted, closes on the next microtask: a call made after an await is a new batch", async () => {
      const { batches, read } = coalescing();

      read([1]);
      await microtasks();
      read([2]);
      await microtasks();

      expect(batches.map(({ inputs }) => inputs)).toEqual([[1], [2]]);
    });

    it("0 closes on the next macrotask: calls made after awaits in the same task share the batch", async () => {
      vi.useFakeTimers();
      const { batches, read } = coalescing({ window: 0 });

      read([1]);
      await microtasks();
      read([2]);
      await microtasks();
      expect(batches).toEqual([]);
      vi.advanceTimersByTime(0);

      expect(batches.map(({ inputs }) => inputs)).toEqual([[1, 2]]);
    });

    it("holds the batch open that many milliseconds from its first call", async () => {
      vi.useFakeTimers();
      const { batches, read } = coalescing({ window: 5 });

      read([1]);
      vi.advanceTimersByTime(4);
      read([2]);
      expect(batches).toEqual([]);
      vi.advanceTimersByTime(1);
      read([3]);
      vi.advanceTimersByTime(4);
      expect(batches.map(({ inputs }) => inputs)).toEqual([[1, 2]]);
      vi.advanceTimersByTime(1);

      expect(batches.map(({ inputs }) => inputs)).toEqual([[1, 2], [3]]);
    });
  });

  describe("max", () => {
    it("closes a batch as soon as it is full, and runs the overflow while that batch is held", async () => {
      vi.useFakeTimers();
      const { batches, read } = coalescing({ window: 1_000, max: 2 });

      read([1]);
      read([2]);
      expect(batches.map(({ inputs }) => inputs)).toEqual([[1, 2]]);
      const overflow = read([3]);
      read([4]);

      expect(batches.map(({ inputs }) => inputs)).toEqual([
        [1, 2],
        [3, 4],
      ]);
      batches[1]!.release();
      expect(await overflow).toEqual([6]);
      vi.advanceTimersByTime(1_000);
      expect(batches).toHaveLength(2);
    });

    it("runs a call that a run makes for its own key while an overflow is closing its batch", async () => {
      const { coalesce } = createCoalescer({ max: 3 });
      const ran: number[][] = [];
      let reentrant: Promise<number[]> | undefined;
      const run = async (inputs: number[]): Promise<number[]> => {
        const first = ran.length === 0;
        ran.push(inputs);
        if (first) reentrant = coalesce("key", [9], run);
        return inputs.map((input) => input * 2);
      };

      const reads = [coalesce("key", [1, 2], run), coalesce("key", [3, 4], run)];

      expect(await Promise.all([...reads, reentrant])).toEqual([[2, 4], [6, 8], [18]]);
      expect(ran).toEqual([
        [1, 2],
        [3, 4, 9],
      ]);
    });

    it("never splits one call's inputs: a call that would overflow opens a batch, and one above max runs alone", async () => {
      const { batches, read } = coalescing({ max: 3 });

      read([1, 2]);
      read([3, 4]);
      read([5, 6, 7, 8]);
      await microtasks();

      expect(batches.map(({ inputs }) => inputs)).toEqual([
        [1, 2],
        [3, 4],
        [5, 6, 7, 8],
      ]);
    });
  });
});
