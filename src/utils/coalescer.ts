export type CoalescerOptions = {
  /**
   * How long a batch stays open to further calls. Omitted, it closes on the next microtask, so it
   * holds the calls made in the same tick and adds no delay. A number is that many milliseconds on
   * a timer, so `0` is the next macrotask, as in viem's `batch.multicall.wait`: it also holds calls
   * that arrive after an `await` or from separate I/O callbacks.
   */
  window?: number;
  /**
   * The most inputs a batch carries before it closes early. One call's inputs always share a batch,
   * so a call with more than `max` inputs runs alone. Unlimited when omitted.
   */
  max?: number;
};

export type Coalescer = ReturnType<typeof createCoalescer>;

type Batch = {
  // biome-ignore lint/suspicious/noExplicitAny: one coalescer holds batches of heterogeneous types
  inputs: any[];
  calls: {
    count: number;
    // biome-ignore lint/suspicious/noExplicitAny: one coalescer holds batches of heterogeneous types
    resolve: (outputs: any[]) => void;
    reject: (error: unknown) => void;
  }[];
  // biome-ignore lint/suspicious/noExplicitAny: one coalescer holds batches of heterogeneous types
  run: (inputs: any[]) => Promise<readonly any[]>;
  timer?: ReturnType<typeof setTimeout>;
};

/**
 * Creates a coalescer: calls that share a `key` while a batch is open run as one, without ever
 * waiting on a batch that has started.
 *
 * A batch opens on the first call for its key and closes when its {@link CoalescerOptions.window}
 * ends or it reaches {@link CoalescerOptions.max}. Closing detaches it before its `run` starts, so
 * the next call for that key opens a new batch and runs alongside the earlier one, however long that
 * one takes. Nothing is cached, deduplicated or retried: use `createCoalescingMutex` to serialize
 * work on a resource, or `createDedupe` to share one in-flight promise.
 *
 * All state lives in the returned instance, so only calls given the same coalescer can share a batch.
 *
 * @example
 * const { coalesce } = createCoalescer();
 * const balanceOf = async (owner: Address) =>
 *   (await coalesce("balances", [owner], (owners) => fetchBalances(owners)))[0];
 */
export function createCoalescer({ window, max = Number.POSITIVE_INFINITY }: CoalescerOptions = {}) {
  const open = new Map<string, Batch>();

  /** Takes `batch` out of the map so no later call can join it. False if it was already taken out. */
  const detach = (key: string, batch: Batch) => {
    if (open.get(key) !== batch) return false;
    open.delete(key);
    clearTimeout(batch.timer);
    return true;
  };

  const start = (batch: Batch) => {
    // Inside the executor so a `run` that throws synchronously rejects its batch too.
    new Promise<readonly unknown[]>((resolve) => resolve(batch.run(batch.inputs)))
      .then((outputs) => {
        if (outputs.length !== batch.inputs.length) {
          throw new Error(`[coalescer] run returned ${outputs.length} outputs for ${batch.inputs.length} inputs`);
        }

        let offset = 0;
        for (const call of batch.calls) {
          call.resolve(outputs.slice(offset, offset + call.count));
          offset += call.count;
        }
      })
      .catch((error) => {
        for (const call of batch.calls) call.reject(error);
      });
  };

  const close = (key: string, batch: Batch) => {
    if (detach(key, batch)) start(batch);
  };

  return {
    /**
     * Runs `inputs` in the batch open for `key`, opening one if there is none, and resolves with
     * their outputs in order.
     *
     * A batch runs once, through the `run` of the call that opened it, so calls sharing a `key` must
     * pass interchangeable `run`s: put everything that distinguishes one from another in the key.
     * `run` receives every call's inputs concatenated in call order and must return one output per
     * input in that order. If it rejects, or returns another
     * number of outputs, every call of that batch rejects with the same error and no other batch is
     * affected. No inputs resolve to no outputs without joining a batch.
     */
    coalesce<TInput, TOutput>(
      key: string,
      inputs: readonly TInput[],
      run: (inputs: TInput[]) => Promise<readonly TOutput[]>,
    ): Promise<TOutput[]> {
      if (inputs.length === 0) return Promise.resolve([]);

      return new Promise<TOutput[]>((resolve, reject) => {
        // A `run` may call `coalesce` for this key itself, so none starts until the map is settled.
        const closed: Batch[] = [];
        let batch = open.get(key);
        if (batch !== undefined && batch.inputs.length + inputs.length > max) {
          detach(key, batch);
          closed.push(batch);
          batch = undefined;
        }

        if (batch === undefined) {
          const opened: Batch = { inputs: [], calls: [], run };
          open.set(key, opened);
          if (window === undefined) queueMicrotask(() => close(key, opened));
          else opened.timer = setTimeout(() => close(key, opened), window);
          batch = opened;
        }

        for (const input of inputs) batch.inputs.push(input);
        batch.calls.push({ count: inputs.length, resolve, reject });
        if (batch.inputs.length >= max && detach(key, batch)) closed.push(batch);

        for (const detached of closed) start(detached);
      });
    },
  };
}
