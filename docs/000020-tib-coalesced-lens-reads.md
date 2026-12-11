---
kind: tib
version: 0.0.20
---

# TIB — Coalesced lens reads: share a read among concurrent callers without serializing later ones

A caller that asks a lens for one item at a time, many times in the same tick, should get the RPC
efficiency of one array read without writing its own queue. This TIB adds `createCoalescer` to
`utils` and a `coalesce` option to `readLens`: reads that would send the same request but for their
`args` are combined into one lens read and each is dealt its own page. A wave is detached before its
request starts, so a later wave never waits on an earlier one, however long that one's RPC takes.
`readLens` also takes `blockHash` and `requireCanonical`, which the consumer that prompted this
needs and could only reach through a cast.

## Intent

- **Batch what is waiting, not what is in flight.** Calls that share a key while a batch is open run
  as one. The batch is detached before its I/O starts: another batch at the same key can start and
  finish while the first is stalled, even for the same arguments. The coalescer is not a result
  cache, an in-flight promise cache, or a lock. Every participant settles once, and a rejected batch
  is never replayed as individual requests.
- **Opt-in, and nothing changes without it.** Without `coalesce`, `readLens` sends the request it
  always sent and returns what it always returned.
- **Only provably identical requests combine.** Two reads share a wave when they were given the same
  coalescer and differ in nothing but `args`. A different hash at the same height, a hash against a
  number or a tag, another client, lens, override or policy option: each is its own wave. A canonical
  hash is never downgraded to a number or to `latest`.
- **The caller's view is preserved.** Each read gets `{ results, skipped }` over its own `args`:
  dense results in its order, with its duplicates, and skip indices into its own array. A lens
  decline stays a skip. A read that fails as a whole rejects the reads of its wave, contaminates no
  other wave, and fabricates no empty result.

## Context

Morpho's Quoter observed 515k commitments over 85k polls on Base in one day. Its kernel starts up
to 32 commitment reads together, each pinned to one canonical block hash, and every read has a
deadline. [bots#1052](https://github.com/morpho-org/bots/pull/1052) turns such a wave into one lens
read with a local microtask queue beside a hand-built lens call. That queue is the part worth owning
here: every consumer of the same shape would otherwise write it again.

The serialization the package already has is the wrong tool for it. `createCoalescingMutex` runs one
leader per resource at a time, which is what the cache transport needs to keep a blob consistent. A
timed-out RPC keeps running after its caller has moved on, and behind a mutex keyed by block hash
the next wave would wait for that abandoned request and could expire before it was sent.

## Design

**The coalescer.** `createCoalescer({ window, max })` returns `{ coalesce(key, inputs, run) }`. The
first call for a key opens a batch and schedules its close; later calls append their inputs. Closing
removes the batch from the instance's map, then calls `run(allInputs, calls)` once and slices the
outputs back to each call by position. `run` is the opening call's, so the key must carry everything
that distinguishes one `run` from another. A rejection, a synchronous throw, or a wrong number of
outputs rejects every call of that batch with the same error. All state is in the instance: nothing
is module-level or on `globalThis`, so sharing a batch means sharing the coalescer.

**The window.** With `window` omitted a batch closes on the next microtask, which holds the calls
made in the same tick and adds no latency. A number closes it on `setTimeout(window)`, so `0` is the
next macrotask, as in viem's `batch.multicall.wait`, and also holds calls that arrive after an
`await` or from separate I/O callbacks. `max` closes a batch as soon as it holds that many inputs; a
call whose inputs would overflow the open batch closes it and opens the next, and neither waits on
the other. One call's inputs always share a batch.

**`readLens`.** With `coalesce`, the action builds a wave key from everything the request carries but
its items: `client.uid`, `address`, `factory`, `factoryData`, the block, the caller's state and block
overrides, and the policy it would attach (the arrayified fragment, `batch` with the gas model
resolved for the chain, `cache`, `label`), serialized with sorted keys. The wave's `run` is the
uncoalesced read over the concatenated items, through the same `deployless` or `cache` path, so the
transport still packs, splits, pages and retries exactly as it does for one caller's array. The page
is then spread to one answer per item, with a private sentinel for a skipped item, and each caller
rebuilds its own dense `results` and local `skipped` from its slice. A page that does not account
for every item rejects the wave.

**The block.** `blockHash` with optional `requireCanonical` joins `blockNumber` and `blockTag` as a
third, exclusive way to name the block, passed to viem's `call`, which formats it per EIP-1898.
viem's `call` first sends a block hash in 2.50.3; an older one drops the field and reads `latest`,
so the peer floor moves there.

**Observability.** A wave is one transport request, so it is one wide event, emitted in the
`withLogging` scope that was current when the wave opened. The policy carries `coalescedCalls`, which
both transports report as `eth_call.coalesced_calls`, so the event says how many reads it answered.

## Scope & files

- `src/utils/coalescer.ts`: the coalescer, exported from `utils`.
- `src/actions/read-lens.ts`: the block parameters, taken from viem's `CallParameters`, the `coalesce`
  option, the wave key and the per-caller split. `src/solidity/lens.ts`: built lenses take both.
- `src/transports/state-overrides.ts` and the two `eth_call` handlers: `coalescedCalls` on the
  policy, reported on the wide event. Not part of cache identity.
- `package.json`: viem peer floor `^2.50.3`.

Deliberately unchanged: `createCoalescingMutex` and the cache transport's use of it; `batch`, which
still governs how the transport executes one read; retries, which stay the transport's. There is no
Multicall3 and no transport-wide interception: only `readLens` calls that pass `coalesce` take part.

## Verification

- On a counting upstream, 32 one-item reads issued together are one `eth_call` with
  `{ blockHash, requireCanonical: true }` on the wire, and equal the same reads made alone. Under a
  byte budget of 8 items they are four chunks, all at that block, with the same results.
- The decisive regression, on `deployless` and on `cache` storing nothing: wave A's request is held
  by a controllable upstream; wave B at the same hash is sent and resolves before A is released. With
  A failing instead, A's reads reject, nothing is resent, and B is unaffected.
- A read the cache stores keeps its serialization: B is sent only after A settles.
- Mixed-size reads, duplicates, an empty read and declines are each dealt their own page. Twelve
  one-parameter differences each keep a read out of the wave, as do another client and another
  coalescer.
- The window and `max` are proven on the coalescer under fake timers.
- Against Anvil, a built lens reads an older block by its hash, fails on a hash no block has, and
  two reads given one coalescer are one `eth_call`.

## Open risks

- **Blast radius grows with the window.** A wave fails as a whole, so a longer window puts more
  callers behind one failed request. The default adds none beyond the caller's own tick.
- **Compatibility is syntactic.** Parameters are compared as given. Two reads that differ only in
  the letter case of an address, or in whether they state the default tag, run as two waves: correct,
  but not combined.
- **The wave's event belongs to its opener.** Reads from several `withLogging` scopes share one
  event under the first scope's logger and context; the others emit nothing.

## Notes

**Why the key is the request rather than a list of fields.** Listing what must match invites the
field someone forgets. Everything `readLens` sends is already serializable, the policy included, so
the key is the request with its items removed, and a parameter added later is part of it by default.

**Why items are not deduplicated.** Two callers asking for the same item cost one extra element.
Deduplicating would mean encoding every item to compare it, on every read, to save that. The cache
transport already deduplicates what it stores, and per-item functions are elementwise by contract,
so a repeated item is harmless.

**Why a cached read still waits.** With `cache: { blobKey, ttl }` the cache transport runs the read
under its per-blob mutex, which is what keeps the blob's read-modify-write consistent. Coalescing
still merges each wave there; it cannot make two waves overlap, and it does not try to.

**Adopting it in bots.** `createCommitmentLensRead` in bots#1052 builds its call through the repo's
`readDeploylessBatchLens`, so releasing this removes nothing there by itself. To adopt it, replace
the local queue and its flush with one `readLens` per commitment:

```ts
const coalescer = createCoalescer()

return async (id, at) => {
  const group = midnightCommitmentGroup(id)
  const { results, skipped } = await readLens(client, {
    ...commitmentLens().with(parameters.midnight, parameters.maker),
    functionName: 'consumed',
    args: [group],
    blockHash: at.hash,
    requireCanonical: true,
    batch: { envelope: 'initcode' },
    coalesce: coalescer,
  })
  if (skipped.length > 0) throw new CommitmentDeclinedError(group)
  return { consumed: results[0], neutralized: results[0] >= MAX_OFFER_CAP }
}
```

That keeps what the PR relies on. Canonical pinning is the two block parameters instead of the
`blockTagAt` cast. The initcode envelope is the same `batch`, and part of the wave key. The maker is
a constructor argument, so it is in `factoryData` and two makers never share a wave. A declined group
is the caller's own `skipped`, so it rejects alone, and a failed request rejects the wave, as today.
What differs: a group read twice in one wave travels twice, and one coalescer should be created per
reader, beside the client. bots must also move to a viem-dlc release that carries this.

## Derivation

- **Ported, not designed.** morpho-apps' `@repo/cache` has a coalescer with the same window and cap
  and the same detach-on-close. It is private to that repository, tied to its result cache, and
  keeps its batches on `globalThis`; its overflow past `max` also waits for the full batch in flight,
  which is the stall this work exists to avoid. The design here is that one with instance state and
  without the wait. Moving `@repo/cache` onto it is separate work; its `window: 0` means "same
  microtask", which maps to omitting `window` here.
- **A module-level default scope was declined.** viem keeps its batch schedulers in a module map
  keyed by client. That is hidden sharing between unrelated callers, so the scope is an instance the
  caller creates and passes, like the package's other `create*` utilities.
- **`0` is a macrotask, not "no delay".** viem's `wait: 0` is `setTimeout(0)`, and that meaning is
  kept. No delay is the absence of `window`.
