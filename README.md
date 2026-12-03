# @morpho-org/viem-dlc

A collection of flexible [viem](https://viem.sh) extensions with a focus on intelligent caching.
Provides composable transport wrappers for optimized `eth_getLogs` and deployless `eth_call`
handling with caching, rate limiting, automatic request splitting, and oversized-log filtering.

## Installation

```bash
pnpm add @morpho-org/viem-dlc
```

Also available on the [GitHub Package Registry](https://npm.pkg.github.com).

## Tutorials

Four interactive tutorials — `eth_getLogs`, `eth_call`, transport composition, and observability —
live in [`playground/`](./playground/README.md). Each is prose interleaved with runnable, editable
steps that call this package against a live endpoint, so every figure they quote is one you can
reproduce.

## Choosing a half

The library has two independent halves, and they answer different questions. Neither is a general
answer to "how do I read chain data"; each has a scale past which something else is the right tool.

| What you need | Use | Holds up to | What replaces it past that |
| --- | --- | --- | --- |
| History and discovery — events over a block range | the `cache` transport | roughly 10 MB of zstd-compressed logs per query in serverless memory (about eight months of Morpho Vault V2 history), or roughly 100 MB on a developer machine (every Morpho Blue borrow event ever emitted) | an indexer surfacing raw events |
| The freshest current state — the same question about many subjects, right now | a batched lens read: `readLens`, or `deployless` with `policy` | tens of thousands of elements before a provider's gas budget binds | an indexer accumulating derived state |

The rule of thumb: **index for history and discovery, read a lens for the freshest current state.**
Most systems want both — discover the subject list from logs, then read its live state through a
lens.

### When a lens fits

A lens fits when you ask the same question about many subjects and each answer stands alone. That
independence is a hard requirement rather than a preference — see the
[semantic requirement](#eth_call-policy) on `policy`. It fits best when you want the current block
rather than history, and when the answer is derived from several storage reads rather than sitting
in one field.

**Against a `multicall`, almost always.** Whatever the provider's gas cap and rate limits, a lens
sends less calldata, decodes faster, and splits under pressure instead of failing. A low gas cap
means more calls to answer the same list; it does not mean `multicall` would have done better,
because a `multicall` aggregates into one call under one gas budget. One item that burns unbounded
gas fails the whole batch, and every retry fails the same way — so anyone who can get an address
into your input list can trigger that deliberately. This library bisects the offender out instead,
which costs a few extra round trips rather than the query.

**Against an indexer that accumulates derived state, usually — until the budget binds.** Such an
indexer has to be deployed, backfilled, and kept correct across reorgs, and what it serves is always
at least one block stale. A lens reads live chain state with nothing to stand up, and freshness is
guaranteed by construction. The provider's gas cap and rate limit are what eventually bite; past
that point there is a real trade, and the usual split is derived state from an indexer plus a lens
for the fast-moving inputs.

### When caching logs fits

Caching does an indexer's job up to a point. For history and discovery the two are interchangeable
until the query outgrows its host, at the sizes in the table above. Past that, indexing is required
rather than preferred.

It is also the fastest way to start, because there is nothing to deploy and nothing to backfill.
That is what makes it the right choice for experimentation and for standing something up quickly,
and it is worth knowing which of those two properties you are relying on: a cache that has quietly
become the thing you index with will hit its ceiling as a surprise.

## Observability (optional)

This library can emit structured events through a logger you provide. The expected
shape is a structural subset of [`loglayer`](https://www.npmjs.com/package/loglayer)
— a `LogLayer` instance satisfies it directly — but `loglayer` is **not** a declared
peer dependency, so it isn't installed transitively and isn't required to typecheck.
Pass any value matching the exported `Logger` interface (`child`, `withContext`,
`withMetadata`, `withError`, `info`, `warn`, `error`, `metadataOnly`).

```bash
pnpm add loglayer    # only if you want to use it as the logger
```

If you don't call `withLogging`, the library emits nothing and the dep is irrelevant.

```ts
import { withLogging } from '@morpho-org/viem-dlc'

await withLogging(() => client.request({ method: 'eth_getLogs', params: [filter] }), {
  logger,           // anything satisfying the `Logger` interface, such as a LogLayer instance
  service: 'indexer', // extra opts become context fields on every event
})
```

Each outermost `client.request` made inside a `withLogging` scope emits a single
`"concluded"` wide event. Transports contribute flat, queryable fields under their
key — `viem-dlc-failover.succeeded_index`, `viem-dlc-logs-divider.logs_fetched` —
and layers crossed many times per call, such as the divider once per chunk,
accumulate totals there, such as `viem-dlc-logs-sieve.logs_dropped`. If a call crosses
several *instances* of the same transport — say, one cache per failover branch — later
instances are suffixed `.1`, `.2`, ... in first-touch order, which is stable for a
given composition. Every layer also stamps a per-instance `crossings` count, so the
event records which transports the call traversed and how many times each. Call-level
fields are `call_id`, `chain_id` (when the client has a chain), `duration_ms`, and `status`
(`"ok"` or `"error"`). Failed calls
emit at `error` level with the error attached via `withError`, so hosts that forward
`withError` entries to an error reporter such as Sentry capture them automatically.

## Transports

### `deployless`

Splits a deployless `eth_call` into as many calls as it takes. It intercepts only calls carrying
the `policy(...)` sentinel in `stateOverride`: it re-packs the marked input array into one or more
deployless-factory calls under a wire byte budget — the chain's initcode limit, and the transport's
`batchSize` where stated — and aggregates the pages that come back. It forwards everything else
unchanged.
No gas figure is load-bearing: the envelope calls the lens's per-item function once per element
in its own frame and reports how far it got, so a chunk adapts to whatever gas the node grants —
see [Paginated lenses](#paginated-lenses). An optional `gasLimit` lets the opening wave
anticipate the grant, and rides as each chunk's `gas` on chains that need it (see
[Chains](#chains)). A chunk's elements ride inside the envelope's initcode by default, so the
chain's initcode limit bounds it; with `batch.envelope: 'override'` the envelope is placed by state
override instead and only the frame's gas and the provider's request size bound a chunk. Most
callers reach it through [`readLens`](#readlens) rather than building the call by hand.

```ts
import { createPublicClient, defineChain, encodeFunctionData, http, parseAbiItem } from 'viem'
import { mainnet } from 'viem/chains'
import { call } from 'viem/actions'
import { deployless } from '@morpho-org/viem-dlc/transports'
import { arrayifiedAbi, policy } from '@morpho-org/viem-dlc/actions'
import { chainConfig, ethereumFacts } from '@morpho-org/viem-dlc/chains'

// The lens implements `positionOf((bytes32,address)) view returns ((uint256,uint128,uint128))`;
// the array-shaped fragment the wire carries is derived from it.
const positionsAbi = arrayifiedAbi(
  parseAbiItem('function positionOf((bytes32 id, address user) input) view returns ((uint256,uint128,uint128))')
)

// The chunk rides as initcode, which the chain's limit bounds — see [Chains](#chains).
const chain = defineChain({ ...mainnet, ...chainConfig }).extend({ viemDlc: ethereumFacts })

const client = createPublicClient({ chain, transport: deployless(http(rpcUrl)) })

const result = await call(client, {
  factory,
  factoryData,
  to,
  data: encodeFunctionData({ abi: [positionsAbi], functionName: 'positionOf', args: [inputs] }),
  stateOverride: [policy({ abi: positionsAbi, batch: { compress: true } })],
})
```

If `policy.cache` is present, `deployless(...)` ignores it and stays in split-only mode.
Use `cache(...)` when you want the same marked calls to populate and read from a backing store.

Both transports take two optional figures about the provider they were pointed at.

`gasLimit` is its `eth_call` gas cap: `deployless(http(rpcUrl), { gasLimit: 50_000_000 })`, or
`gasLimit` beside `binSize` in the `cache` config. Together with the policy's `batch.gas` it sizes
the opening wave. Every later chunk is sized from what the pages report, so a value that is too low
costs a round trip, never a result.

Some chains run an `eth_call` that leaves `gas` unspecified in a fixed default below the cap — Monad
grants 8.1M, and promotes only on out-of-gas, which a paging envelope never is. On those chains the
transports also send `gasLimit` as every chunk's `gas`, and a value above the provider's cap makes
the node reject the request. State the cap the provider documents. Whether a chain behaves this way
is a fact the chain carries; [Chains](#chains) records it.

`batchSize` is the largest request the provider accepts, in bytes of a chunk's `eth_call` `data`.
State what the provider documents, often a few megabytes.

Behind `failover`, each branch states its own.

With observability enabled, batching reports `elements_requested` / `elements_fetched`,
`nominal_batches` and `batch_bytes` (sizes of the initial packing against the wire budget;
halved and continued chunks are not resampled), and `splits_*` for chunks halved after an
error: `splits_size` (413 / initcode-size errors) and `splits_timeout`. The envelope's prologue
grows with the chunk only by the copy of its bytes, which the packer prices, so a frame that dies
without reporting is a constructor too heavy for the node's cap, surfaced as an error rather than
halved. Pagination is normal rather than a failure and gets its own
fields: `pages_continued` (responses that stopped early; the elements they did not reach are pooled
and re-packed together), `flushes` (the requests those pooled elements were re-packed into, split
into `flushes_full`, `flushes_drain` and `flushes_eager` by what released them — see
`batch.continuations`), `continuation_depth_max` (the longest chain of pages behind pages),
`page_adjudicated` (elements per page, as a stat — a lens yielding ~1 per page is
pathological), `pages_all_skipped` (pages whose every element reverted — a per-item selector the
lens does not implement is one cause), `attempts_unresolved` (elements a frame's gas could not
resolve, whether the per-item frame died or the envelope refused to start it), `pages_escalated`
(singleton retries those cost), and, matching the response's
`skipped` array: `elements_missing` in total, of which `elements_declined_oversize` could not fit
a chunk alone under the byte budget and `elements_unresolved` were gas-terminal even alone —
the subset another provider with a higher cap might still serve.

Every page also reports what its attempts cost, and the request pools it: `frame_gas` (the gas a
frame had for attempts, on the smallest frame seen), `fixed_gas` (what a frame spent before its
first attempt — prologue, lens deploy and reserve — less the copy of the chunk's own bytes, so the
figure does not depend on how large the observed pages were), `item_gas_avg` / `item_gas_stddev` /
`item_gas_max` per attempt, and `gas_limit_observed`, the `eth_call` gas cap the provider actually
granted, read back from the frame, the prologue and the calldata's intrinsic gas. Every chunk after
the opening wave is packed from these; they are also the numbers the opening wave takes as
configuration: `fixed_gas`, `item_gas_avg` and `item_gas_stddev` go to the policy's
`batch.gas`, and `gas_limit_observed` to each transport's `gasLimit` (stamped as `gas_limit` when it
applied). Take them over a representative window; a `gas_limit` above `gas_limit_observed` is a
cap the provider has since lowered. Costs depend on which items share a frame: grouping related
elements warms storage they share and lowers `item_gas_avg`, shuffling makes the rate uniform
across chunks; results align to `args` in either order. A full cache hit or an empty input makes
no upstream call and carries none of these fields.

Delivery has its own fields: `chunks_override` and `chunks_initcode` (requests sent in each
delivery), `override_fallbacks` (ranges re-fetched as initcode, split into
`override_fallbacks_unsupported`, `override_fallbacks_unproven` and `override_fallbacks_exhausted`
by what the failed chunk proved). A provider that never honours overrides shows one unsupported
fallback per request; turn the option off for it.

### `cache`

Caches `eth_getLogs` and `eth_call` through one transport. It composes five layers: oversized-log
filtering (`logsSieve`), log enrichment (`logsEnricher`), rate limiting (`rateLimiter`), request
splitting (`logsDivider`), and caching. It needs a `chain` on the client, so that it can namespace
cache keys by chain ID.

```ts
import { createPublicClient, http } from 'viem'
import { mainnet } from 'viem/chains'
import { cache, createSimpleInvalidation } from '@morpho-org/viem-dlc/transports/cache'
import { LruStore } from '@morpho-org/viem-dlc/stores'

const transport = cache(http(rpcUrl), [
  {
    binSize: 10_000,
    store: new LruStore({ maxBytes: 100_000_000 }),
    invalidationStrategy: createSimpleInvalidation(),
  },
  {
    maxBlockRange: 100_000,
  },
  {
    retryCount: 3,
    retryDelay: 1_000,
    blockTimestamp: false,
  },
  {
    maxBytes: 8_192,
  },
  {
    maxRequestsPerSecond: 10,
    maxBurstRequests: 5,
    maxConcurrentRequests: 5,
  },
])

const client = createPublicClient({ chain: mainnet, transport })
```

`binSize` sets the granularity of a cache entry. The transport aligns requests to bin boundaries
so that overlapping windows hit the same entries, and it sets the `logsDivider` config's `alignTo`
from `binSize` for you. Smaller bins invalidate more precisely and cost more entries; larger bins
do the opposite.

The package ships two invalidation strategies:

- `createSimpleInvalidation(minAgeMs?, maxAgeDays?, numHotBlocks?, avgInvalidationsPerRequest?)` — entries near the chain tip are always refetched; older entries are probabilistically invalidated based on age.
- `createExponentialInvalidation(alphaAge?, maxAgeDays?, alphaBlocks?, scaleBlocks?)` — exponential model with separate time and block-age factors.

### `failover`

Dispatches a request across several RPC providers, each with its own limits. Each branch is a
fully-built per-provider stack carrying its own `maxBlockRange` and, optionally, its own `gasLimit`.
Deployless lenses adapt to each node's grant on their own, and the cap sizes the opening wave.

`failover` builds each branch once, at composition time, so stateful inner transports — coalescing
mutexes, rate-limiter token buckets — persist across requests instead of being rebuilt per call.
viem's stock `fallback` rebuilds the active branch on every request, which disables those features.

```ts
import { createPublicClient, http } from 'viem'
import { mainnet } from 'viem/chains'
import { failover } from '@morpho-org/viem-dlc/transports'
import { cache, createSimpleInvalidation } from '@morpho-org/viem-dlc/transports/cache'
import { LruStore } from '@morpho-org/viem-dlc/stores'

const store = new LruStore({ maxBytes: 100_000_000 })
const sharedConfig = { binSize: 10_000, store, invalidationStrategy: createSimpleInvalidation() }

const transport = failover([
  cache(http(rpcUrlA), [sharedConfig, { maxBlockRange: 100_000 }]),
  cache(http(rpcUrlB), [sharedConfig, { maxBlockRange: 10_000 }]),
])

const client = createPublicClient({ chain: mainnet, transport })
```

Each branch's `logsDivider` chunks requests at its own `maxBlockRange`, so neither provider
is sized for the lowest common denominator. The shared `Store` means partial fetches from
branch A persist in cache and are visible to branch B on fallover, making recovery cheap.

`failover` only sees errors that escape per-branch halving (`logsDivider` range-halving and
`deployless` halving run inside each branch first). By default, contract reverts and
user-rejection errors propagate immediately instead of triggering fallover — pass a custom
`shouldThrow` to override:

```ts
import { defaultShouldThrow, failover } from '@morpho-org/viem-dlc/transports'

failover([branchA, branchB], {
  shouldThrow: (err) =>
    defaultShouldThrow(err) ||
    [401, 402, 403].includes((err as { status?: number })?.status ?? 0),
})
```

### `logsDivider`

Splits a large `eth_getLogs` request into smaller chunks, retrying failures and aligning
boundaries on request. It composes `rateLimiter` for rate and concurrency limits, `logsEnricher`
for enrichment, and `logsSieve` for oversized-log filtering.

```ts
import { createPublicClient, http } from 'viem'
import { logsDivider } from '@morpho-org/viem-dlc/transports'

const transport = logsDivider(http(rpcUrl), [
  {
    maxBlockRange: 100_000,
    alignTo: 10_000,
  },
  {
    retryCount: 3,
    retryDelay: 1_000,
    blockTimestamp: false,
  },
  {
    maxBytes: 8_192,
  },
  {
    maxRequestsPerSecond: 10,
    maxConcurrentRequests: 5,
  },
])

const client = createPublicClient({ transport })

const logs = await client.request({
  method: 'eth_getLogs',
  params: [
    filter,
    undefined,
    {
      onLogsResponse: ({ logs, fromBlock, toBlock }) => {
        /* progressive updates */
      },
    },
  ],
})
```

### `logsEnricher`

Enriches `eth_getLogs` responses with data that standard RPCs omit. Today it populates
`blockTimestamp` by fetching block headers. It drops logs whose block was reorged away, without
reporting them.

```ts
import { createPublicClient, http } from 'viem'
import { logsEnricher } from '@morpho-org/viem-dlc/transports'

const transport = logsEnricher(http(rpcUrl), [{
  retryCount: 3,
  retryDelay: 1_000,
  blockTimestamp: true,
}])

const client = createPublicClient({ transport })
```

### `logsSieve`

Filters `eth_getLogs` responses by estimated UTF-8 payload size. It drops any `RpcLog` whose
serialized size exceeds `maxBytes`, without reporting it. `logsDivider(...)` and `cache(...)` already
compose this transport by default; use `logsSieve(...)` directly when filtering is all you need.

```ts
import { createPublicClient, http } from 'viem'
import { logsSieve } from '@morpho-org/viem-dlc/transports'

const transport = logsSieve(http(rpcUrl), [{ maxBytes: 8_192 }])

const client = createPublicClient({ transport })
```

### `rateLimiter`

Limits request rate with a token bucket, bounds concurrency, and schedules by priority. With
observability enabled it reports `queue_wait_ms` (admission wait, summarized over
every crossing in the call), which separates time spent queued behind your own limits
from time spent waiting on the upstream RPC:

```ts
import { createPublicClient, http } from 'viem'
import { rateLimiter } from '@morpho-org/viem-dlc/transports'

const transport = rateLimiter(http(rpcUrl), [
  {
    maxRequestsPerSecond: 10,
    maxBurstRequests: 5,
    maxConcurrentRequests: 3,
  },
])

const client = createPublicClient({ transport })

await client.request({
  method: 'eth_getLogs',
  params: [
    filter,
    {
      __rateLimiter: true,
      priority: 0,
    },
  ],
})
```

## Chains

Two things this package needs are facts of the chain rather than of the caller, so the chain the
client is built with carries them, on viem's `extendSchema`:

- **`ethCall.gasWhenUnspecified`** — the frame a request that leaves `gas` unspecified runs in:
  the provider's whole cap (`providerCap`, geth), or a fixed default below it (`fixedDefault`;
  Monad grants 8.1M and promotes only on out-of-gas, which a paging envelope never is). The
  transports send `gasLimit` as each chunk's `gas` on a `fixedDefault` chain and nothing elsewhere,
  so `gas_limit_observed` reads the true cap wherever a node would reveal it.
- **`ethCall.gasAboveCap`** — what the node does with a `gas` above the provider's cap: `clamped`
  (geth) or `rejected` (Monad, `gas limit too high`).
- **`maxInitcodeSize`** — the largest initcode the chain's nodes accept. An initcode-delivered
  chunk's bytes *are* the initcode, so this bounds one; EIP-3860's 49 152 nearly everywhere, 262 144
  on Monad.

Nothing is assumed. `ethereumFacts` and `monadFacts` are the two this package has probed; attach one
of them, or state your own for a chain neither describes, and nothing needs upstreaming here:

```ts
import { defineChain } from 'viem'
import { monad } from 'viem/chains'
import { chainConfig, monadFacts } from '@morpho-org/viem-dlc/chains'

const chain = defineChain({ ...monad, ...chainConfig }).extend({ viemDlc: monadFacts })

const client = createPublicClient({ chain, transport: deployless(http(rpcUrl)) })
```

A fact that is missing when it is needed throws, naming the chain: stating a `gasLimit` needs the
`eth_call` behaviour and fails when the client is built, and packing a chunk as initcode needs the
initcode limit and fails on the first read. An override-delivered read with no `gasLimit` needs
neither, so it works on a chain carrying nothing — which means a provider that stops honouring state
overrides can surface the error later than the code that caused it.

This needs viem 2.43 or newer, where `extendSchema` arrives.

## Stores

Key-value stores. Each implements the `Store` interface:

```ts
interface Store {
  get(key: string): MaybePromise<Buffer[] | null>
  set(key: string, value: Buffer[]): MaybePromise<void>
  delete(key: string): MaybePromise<void>
  flush(): MaybePromise<void>
}
```

| Store | Import | Description |
| --- | --- | --- |
| `LruStore` | `@morpho-org/viem-dlc/stores` | LRU cache with configurable byte-size limit |
| `TtlStore` | `@morpho-org/viem-dlc/stores` | Wraps any store with an absolute per-entry TTL — bounds how long a warm tier may diverge from a fresher source behind it |
| `MemoryStore` | `@morpho-org/viem-dlc/stores` | Simple in-memory Map (prefer `LruStore`) |
| `HierarchicalStore` | `@morpho-org/viem-dlc/stores` | Layered stores — reads fall through, writes fan out |
| `ThrottledStore` | `@morpho-org/viem-dlc/stores` | Rate-limits writes, coalescing bursts per key under a max staleness timeout |
| `CompressedStore` | `@morpho-org/viem-dlc/stores` | Transparent zstd compression (Node/Bun only) |
| `NodeFsStore` | `@morpho-org/viem-dlc/stores` | One file per key on the local filesystem, atomic writes (Node/Bun only) |
| `UpstashStore` | `@morpho-org/viem-dlc/stores/upstash` | Upstash Redis with automatic value sharding and atomic writes |
| `VercelStore` | `@morpho-org/viem-dlc/stores/vercel` | Vercel Blob; `createOptimizedVercelStore` returns the same pre-composed stack as Upstash's |

### Composing stores

Stores nest, because anything that wraps a store is itself a store. `createOptimizedUpstashStore`,
exported from `@morpho-org/viem-dlc/stores/upstash`, returns a pre-composed stack:

```
LruStore (fast, in-process)
  └─ ThrottledStore (coalesces writes)
       └─ UpstashStore (durable, remote)
```

```ts
import { createOptimizedUpstashStore } from '@morpho-org/viem-dlc/stores/upstash'

const store = createOptimizedUpstashStore({
  maxRequestBytes: 1_000_000,
  maxWritesPerSecond: 300,
})
```

`TtlStore` wraps any store to cap how long its entries stay warm. Fronting a shared remote with a
TTL-bounded in-memory tier keeps reads fast while ensuring a cross-instance write is masked for at
most `ttlMs` — after which the read falls through to the authoritative remote (a plain `LruStore`
front would pin the stale copy for the whole process lifetime):

```ts
import { HierarchicalStore, LruStore, TtlStore } from '@morpho-org/viem-dlc/stores'

const store = new HierarchicalStore(
  [new TtlStore(new LruStore({ maxBytes: 100_000_000 }), { ttlMs: 60_000 }), remote],
  { populateOnMiss: true },
)
```

## Actions

### `getLogs2`

Replaces viem's `getLogs`, adding cache-layer `search` pre-filtering and streaming `reduce`. It
needs a client whose transport uses the `cache()` wrapper — that is, one whose `rpcSchema` is
`CacheSchema`.

`search` is a regex matched against raw NDJSON before parsing — use hex-encoded values
(address fragments, topic prefixes) to skip expensive `JSON.parse` calls on irrelevant batches.
`reduce` folds over decoded logs in order, keeping memory proportional to the accumulator
rather than the full result set.

```ts
import { parseAbiItem } from 'viem'
import { getLogs2 } from '@morpho-org/viem-dlc/actions'

const logs = await getLogs2(client, {
  address: '0x...',
  event: parseAbiItem('event Transfer(address indexed, address indexed, uint256)'),
  fromBlock: 18_000_000n,
  toBlock: 19_000_000n,
  search: 'deadbeef',
  reduce: (acc, log) => {
    acc.push(log) // log.args is already decoded
    return acc
  },
})
```

### `readLens`

Reads a [paginated lens](#paginated-lenses): the lens's per-item function, called once per element
of `args` through the `deployless` or `cache` transport. Takes the same deployless-factory
descriptor as viem's `readContract` (`abi`, `address`, `factory`, `factoryData`) plus the `policy`
options; returns `{ results, skipped }`, with `results` typed from the per-item function's return
type and `skipped` the indices into `args` that were not served.

```ts
import { readLens } from '@morpho-org/viem-dlc/actions'

const { results, skipped } = await readLens(client, {
  ...healthLens.with(MORPHO),          // abi, address, factory, factoryData
  functionName: 'healthOf',            // f(T) returns (U), one parameter, one value
  args: inputs,                        // T[]
  batch: { compress: true },
  cache: { blobKey: 'blue-health', ttl: 60_000 },
})
```

A partial result is a **successful response**: `skipped` merges elements the lens declined
(its per-item call reverted), elements declined client-side for size, and elements
that ran out of gas even when retried alone. Check it if you need every element.

### `eth_call` `policy`

The lower-level marker `readLens` attaches for you: a `stateOverride` entry that tells the
`deployless` or `cache` transport to treat a deployless `eth_call` as a paginated lens read. The
call is encoded against the array-shaped fragment `f(T[]) returns (U[] results, uint256[] skipped)`,
which never exists on-chain; `arrayifiedAbi` derives it from the per-item function. Use it when you
want plain `readContract`/`call` instead of `readLens`. Element bytes round-trip through the cache
untouched, so tuples, nested arrays, and other complex element types are supported.

```ts
policy(opts: {
  abi: AbiFunction              // arrayifiedAbi(itemFragment)
  batch?: {
    compress?: boolean
    gas?: { fixed: number; item: { avg: number; stddev?: number } }
    continuations?: 'fill' | 'eager'
    envelope?: 'initcode' | 'override'
  }
  cache?: {
    blobKey: string
    ttl: number
    delta?: number
  }
})
```

- **`opts.abi`** — the array-shaped fragment from `arrayifiedAbi`. Build it from the per-item
  fragment in the contract's real ABI: the transport derives the per-item selector from it, and a
  selector the lens does not implement fails as a page that skips every element.
- **`opts.batch`** — optional batching config. What bounds a chunk's bytes is not here: the chain
  states its initcode limit and the transport states the provider's `batchSize`.
- **`opts.batch.compress`** — FastLZ-compress calldata on the wire, so more elements fit per
  chunk at the cost of encoding time and decompression gas. The envelope decompresses element by
  element as it attempts them, so a highly compressible chunk pages like any other and costs
  nothing before its first element.
- **`opts.batch.gas`** — the lens's cost, in the units the wide event reports it: `fixed` from
  `fixed_gas`, what a frame spends before its first attempt less the copy of the chunk's own bytes,
  `item.avg` and `item.stddev` from `item_gas_avg` and `item_gas_stddev`. Together with the
  transport's `gasLimit` it sizes the
  opening wave: a chunk is as many elements as fit the cap after the calldata's intrinsic gas and
  `fixed`, with the same headroom for the spread that continuations keep. Every later chunk is
  sized from what the pages report, so this only matters until the first attempt has been costed:
  understating the cost costs one continuation, overstating it costs extra parallel requests. A property of the
  lens, so one value serves every provider and chain.
- **`opts.batch.continuations`** — when the elements a page did not reach are re-sent. `fill`
  (the default) pools them across pages: a full page's worth goes at once, the remainder once no
  earlier chunk that could still add to it is in flight, so small tails from many pages travel
  together. `eager` sends every tail as soon as its page lands: more requests, no waiting.
  Anything else reads as `fill`.
- **`opts.batch.envelope`** — how a chunk reaches the node. `initcode` (the default) creates the
  envelope with the elements trailing it, bounded by the chain's initcode cap. `override` calls the
  envelope at a fixed address placed by `eth_call`'s state-override parameter, so the frame's gas is
  the only bound; a provider that does not honour overrides is detected on the opening wave and the
  range re-fetched as initcode, at the cost of one wasted wave per request, which
  `override_fallbacks_unsupported` reports. It pays only when bytes bind, which the wide event says: `(gas_limit_observed − fixed_gas) /
  item_gas_avg` well above `elements_requested / nominal_batches`.
- **`opts.cache`** — optional cache config, honored by `cache(...)` only. If omitted,
  or when used with `deployless(...)`, `batch` is still honored without caching.
- **`opts.cache.blobKey`** — identifies the backing store blob. Requests with the same
  `blobKey` share storage; different `blobKey`s are isolated into different blobs.
- **`opts.cache.ttl`** — maximum age in milliseconds before a cached entry is
  considered stale.
- **Semantic requirement** — the per-item function must be elementwise: each served value, and
  each decline, depends only on its own element plus shared chain state, never on other elements,
  their multiplicity, their order, or the gas the frame happened to have.
- **`opts.cache.delta`** — XFetch early-refresh scale in milliseconds. On each
  freshness check the handler samples `u ~ Uniform(0, 1]` and treats the entry as
  stale once `age - delta * ln(u) >= ttl`, so entries may refresh up to several
  `delta` before `ttl` but never later. Desynchronizes refreshes across many keys
  populated together, avoiding stampedes. Based on Vattani et al., "Optimal
  Probabilistic Cache Stampede Prevention" (2015), assuming constant recompute
  cost. Defaults to 0 (disabled).

The cache derives keys from `(targetTo, factory, factoryData, selector, inputElement)`,
so repeat elements collapse into a single blob entry and novel elements are appended to
the blob on the next fetch. The handler rejects every tx envelope field besides `data`,
including `from`, `gas` and `value`.

#### Paginated lenses

A lens is one `view` function over one element. That is the whole contract:

```solidity
contract BlueHealthLens {
  IMorpho immutable morpho;
  constructor(IMorpho _morpho) { morpho = _morpho; }

  function healthOf(Input calldata x) external view returns (Health memory) {
    Market memory m = morpho.market(x.id);
    require(m.lastUpdate != 0);          // permanent condition → skipped
    return _health(x.id, m, x.borrower);
  }
}
```

The envelope — the bytecode this package puts in front of every deployless call — reads the element
array, calls the per-item function **once per element in its own frame** with all remaining gas,
and deposits each result straight into the response. Per element, exactly one of three things
happens. The call **returns**: the result is kept. It **reverts** (any reason, any data): the
index goes to `skipped` — so keep per-item reverts to conditions that are permanent, since a
broken dependency is skipped the same way, and the revert reason is not surfaced. It **runs out
of gas**: EIP-150 guarantees the envelope keeps 1/64 of what it forwarded, which is enough to
report that in-band and stop; the transport retries the element once on its own, where it holds
the largest frame a node can grant, and only if it dies there too does it land in the caller's
`skipped`. Before each attempt the envelope also checks that the frame can pay for the memory the
attempt would touch and still report an outcome, priced from the fee schedule; below that, it
stops (or, for element 0, reports it unresolved without attempting).
So a frame never dies mid-page, and the prologue grows with the chunk only by the copy of its
bytes, which the packer prices; a constructor too heavy for a node's cap is reported as an error
rather than halved.

No element type needs a number from the author: static sizes come from the ABI, dynamic inputs
carry their length on the wire, and dynamic results carry theirs in returndata. The envelope
refuses an ill-formed result (`MalformedResult`, surfaced as a protocol error rather than halved).

**Shared work goes in the constructor.** Item frames share no memory, but the counterfactual
deploy runs the constructor inside the same `eth_call`: immutables hold value types, and storage
written in the constructor is readable from every per-item call. EIP-2929 warmth is per
transaction, so the first element to touch a market's storage warms it for all later elements in
the chunk. The constructor runs once per chunk in the prologue, so keep it bounded: one that
exhausts the node's cap fails the request outright.

What the envelope cannot enforce, and the lens must still honor: **skips are deterministic** (a
revert means invalid input or a permanently failing element, never something more gas would pass)
and **values are batching-invariant** (neither a served value nor a decline may depend on
position, batch composition, or `gasleft()`).

**What the caller sees.** `readLens` returns `{ results, skipped }` typed from the per-item
function. Through plain viem, the chunked calls aggregate into one page over the whole input, in
the shape `arrayifiedAbi` declares, so `readContract` and `decodeFunctionResult` work too:

```ts
const pageAbi = arrayifiedAbi(getAbiItem({ abi: healthLens.abi, name: 'healthOf' }))

const [results, skipped] = await readContract(client, {
  ...healthLens.with(MORPHO),
  abi: [pageAbi],                       // after the spread: the real ABI has no array function
  functionName: 'healthOf',
  args: [inputs],
  stateOverride: [policy({ abi: pageAbi })],
})
```

`skipped` is rebased onto the caller's input, and expands across deduplicated inputs, so its
indices always address the array you passed. Elements that ran out of gas even alone depend on
the node's `eth_call` gas cap, so a provider with a higher cap might serve them;
`elements_unresolved` counts them in the wide event.

### `getDeploymentBlockNumber`

Finds the block a contract was deployed at, by binary search over `getCode`.

```ts
import { createPublicClient, http } from 'viem'
import { mainnet } from 'viem/chains'
import { getDeploymentBlockNumber } from '@morpho-org/viem-dlc/actions'

const client = createPublicClient({ chain: mainnet, transport: http() })

const block = await getDeploymentBlockNumber(client, {
  address: '0x...',
})
```

## Solidity lenses in TypeScript

A lens can be written inline, in any `.ts` or `.tsx` file, in TypeScript syntax with Solidity's
meaning. A build integration compiles it with solc when the file is built or tested and puts its ABI
and bytecode in its place, so production code holds no compiler, no parser and no lens source.

A lens is written with `lens({ … })`: one method, in a const.

```ts
import { lens, uint128, uint256 } from '@morpho-org/viem-dlc/solidity'

export const doubled = lens({
  double(x: uint128): uint256 {
    return uint256(x) * 2n
  },
})

// doubled.abi, doubled.bytecode, and the descriptor viem's deployless calls take.
const result = await client.readContract({ ...doubled.with(), functionName: 'double', args: [21n] })
```

The method is the lens's entry point, and what is written is what is compiled:

- The const's name is the contract's name (`doubled`), so `lens({ … })` is the direct initializer of a
  `const`. Solidity gives no function the name of its contract, so where the method has the const's
  name, the contract is that name followed by `Lens`.
- The method's name, its parameters and its return type are the entry point's. Each parameter and the
  return value is annotated with a type of the package (`uint8` to `uint256`, `int8` to `int256`,
  `address`, `bool` or `boolean`, `bytes32`, `bytes4`, `bytes`, `string`), with a `Struct` class, or
  with `array<T>` for an array of any of these. Several return values are a tuple of them, such as
  `[uint256, bool]`, and a method that returns nothing is annotated `void`. The annotation is read as a name, by the import that brings it: `bigint`,
  `number`, a type alias and a JavaScript array type such as `uint8[]` are refused where they are
  written.
- The method is `view`.
- The body can use everything described below: helpers, module constants, structs, interfaces, the
  built-ins and `assembly`.

The editor's types come from the method alone, with no plugin and no generated file. viem reads them
off `doubled.abi`: `functionName` is `'double'`, the argument is a `bigint` and so is the result. A
`uint8` is a `number` to viem, as it decodes one, a struct class is an object of its fields, an
`array<uint256>` is a `readonly bigint[]`, and several return values are a readonly tuple.

```ts
export const stepped = lens({
  next(x: uint8): uint8 {
    return x + 1n // Solidity's uint8: reverts at 255
  },
})

const next = await client.readContract({ ...stepped.with(), functionName: 'next', args: [254] }) // 255, a number
```

**Arrays and several return values.** `array<T>` is the type `array(T, n)` makes: inside the body it is
indexed and has a `length`, as a Solidity array is, and nothing more. A parameter of an array type is
`calldata`, and a return value is `memory`. Several values are returned as `return [a, b]`, which is
Solidity's `return (a, b)`.

```ts
import { array, lens, uint256 } from '@morpho-org/viem-dlc/solidity'

export const stats = lens({
  stats(xs: array<uint256>): [uint256, uint256] {
    let total = 0n
    for (let i = 0n; i < xs.length; i++) total += xs[Number(i)]!
    return [total, uint256(xs.length)]
  },
})

const [total, count] = await client.readContract({ ...stats.with(), functionName: 'stats', args: [[1n, 2n]] })
```

**Captures.** A lens that reads a contract takes its address when it is read, not when it is built.
Declare the address with `immutable(…)`, and list it before the method:

```ts
import { address, iface, immutable, lens, Struct, uint256, view } from '@morpho-org/viem-dlc/solidity'

export const IERC4626 = iface({ balanceOf: view(address).returns(uint256), convertToAssets: view(uint256).returns(uint256) })
const vault = immutable(IERC4626)
class Position extends Struct({ shares: uint256, assets: uint256 }) {}

export const sharesOf = lens({ vault }, {
  sharesOf(owner: address): uint256 { return vault.balanceOf(owner) },
})
```

Each capture is an immutable of the contract and a constructor argument, in the order listed, and
`with({ … })` takes them by the names listed. A lens lists exactly the immutables it uses: one it uses
and does not list stops the build, and so does one it lists and does not use. Two bindings,
`sharesOf.with({ vault: a })` and `sharesOf.with({ vault: b })`, are one bytecode with two constructor
arguments.

A capture of an interface is given an address, or a contract as viem holds one: `{ address, abi }`,
such as what `getContract` returns. The editor then checks that the contract's ABI declares every
function the interface declares, by name. Any other capture is given the value viem encodes for its
type. A parameter is not annotated with an interface: it takes an `address`, and the body makes the
handle, as `IERC4626(vault).balanceOf(owner)`. The ABI and the decoding of the argument are the same.

**A lens that calls another.** A lens is also its method, and the body of another lens can call it:

```ts
export const positionOf = lens({ vault }, {
  positionOf(owner: address): Position {
    const shares = sharesOf(owner)
    return new Position({ shares, assets: vault.convertToAssets(shares) })
  },
})
```

The method of the lens that is called becomes an internal function of the caller, with the helpers and
the structs it uses: there is one contract and one call, and nothing more is deployed. The caller's ABI
holds its own method alone, so `positionOf` answers to `positionOf(address)` and to nothing else. The
lens that is called reads the caller's immutables, so the caller lists the ones it captures. Names are
never changed: the method that is called shares no name with anything in the caller, and a lens does
not call itself, directly or through another. Each of these stops the build where it is written. A lens
that returns several values is destructured where it is called, as `const [total, count] = stats(xs)`.
Outside a lens body, calling a lens throws.

**`try` on a lens.** A `try` holds one call that leaves the contract, bare or assigned, and Solidity's
`try` takes no other: a call through an interface handle, or a call of another lens.

```ts
export const positive = lens({
  positive(x: uint256): uint256 {
    require(x > 0n, 'zero')
    return x
  },
})

export const checked = lens({
  checked(x: uint256): bool {
    try {
      positive(x)
    } catch {
      return false
    }
    return true
  },
})
```

The call of the other lens is then external: it is printed as `try this.positive(x)`, a call of the
lens to itself, so that a revert inside it is caught. The method that is called becomes a public
function of the caller instead of an internal one, which a call outside the `try` still reaches as an
internal call. So the caller's ABI holds that method too, and the deployed lens answers to its
selector. A `catch` binds nothing, and a `try` has no `finally`.

**Reading many elements.** `each` reads the method once for each element, in as few calls as the node
allows:

```ts
const { results, skipped } = await positionOf.each(client, owners, { with: { vault: vaultContract }, blockNumber })
```

It is [`readLens`](#readlens) with the lens's one method as the function, and it returns what
`readLens` returns: `results` in input order, typed from the method's return type, and `skipped`, the
indices of the elements the method reverted for or that could not be served. The options are `with`,
which is required exactly when the lens has captures, `blockNumber` or `blockTag`, `stateOverride`, and
`batch` and `cache` as [`policy`](#eth_call-policy) takes them. The client reads through the
`deployless` or `cache` transport, and the chain has the deployment proxy named below. A method that does
not take exactly one parameter has no `each`.

Anything else stops the build where it is written: no method or more than one, a getter, a setter, an
async or generator method, an arrow function or a function expression under a key, a computed key, a
spread, a missing annotation, `this`, and any use of the package's `lens` other than the call in place. The build
integration reads the module before its types are erased, so a lens module is built from source, as
every integration here does. A lens has one entry point: what several entry points would read is
several lenses, or one lens that calls the others.

Helpers, structs and module constants are declared beside the lens, and the method uses them:

```ts
import { internal, lens, pure, Struct, uint256 } from '@morpho-org/viem-dlc/solidity'

const WAD = 10n ** 18n

class Quote extends Struct({ gross: uint256, fee: uint256, net: uint256 }) {}

const mulDivDown = internal(pure(uint256, uint256, uint256).returns(uint256), (x, y, d) => (x * y) / d)

export const QuoteLens = lens({
  quote(assets: uint256, price: uint256, feeRate: uint256): Quote {
    const o = new Quote()
    o.gross = mulDivDown(assets, price, WAD)
    o.fee = mulDivDown(o.gross, feeRate, WAD)
    o.net = o.gross - o.fee
    return o
  },
})

// The ABI of a lens with immutables also lists its constructor, an entry without a name.
const quote = await client.readContract({ ...QuoteLens.with(), functionName: 'quote', args: [assets, price, feeRate] })
```

`.with()` deploys the lens inside the call, through the deterministic deployment proxy at
`0x4e59b44847b379578588920cA78FbF26c0B4956C`, which must exist on the chain at the block being read.

Read a body as Solidity. Arithmetic happens at the operands' width and reverts on overflow, solc is
the type checker, and a body never runs as JavaScript. The declarations give the editor its types:
`quote` above has the fields `gross`, `fee` and `net`, with no generated file.

A local takes the type of its initializer, and a type annotation on it is accepted only where it
names exactly that type, by the package's own type or by a struct the module declares: any other,
such as `const wide: uint256 = narrow` or `const wide: bigint = narrow`, stops the build, and the
conversion is written instead, `const wide = uint256(narrow)`.

A lens is written in one expression, `const name = lens({ … })`, with `lens` imported from the
package itself. Any other use of `lens` stops the build: `lens` passed on, exported, re-exported with
`export *`, or read off a namespace import in any way but `namespace.lens`, would leave a lens that is
never compiled. For the same reason a module takes the package's names from an import declaration:
`import('@morpho-org/viem-dlc/solidity')` and `require('@morpho-org/viem-dlc/solidity')` stop the build
where they are written. Only a load whose specifier is written in place is checked: one whose
specifier is held in a variable, such as `import(name)` or a call of what `createRequire` returns, is
not seen, and is not supported.

Every name is printed in Solidity as it is written, and none is changed. Two declarations of one lens
cannot share a name, and none can have the name of the contract or of the entry point: the build stops
at the second. A constant is printed in place, so its name is free.

### Entry points

| Import | What it is | Needs |
| --- | --- | --- |
| `@morpho-org/viem-dlc/solidity` | What a lens module imports: `lens`, the types, `Struct`, `view`, `pure`, `iface`, `internal`, `immutable`, `library`, and what a body can call | `viem` |
| `@morpho-org/viem-dlc/solidity/yul` | The opcodes of an `assembly` block | nothing |
| `@morpho-org/viem-dlc/solidity/vite` | The plugin for Vite, Vitest, Rolldown and tsdown | `solc`, `oxc-parser`, `@typescript-eslint/scope-manager` |
| `@morpho-org/viem-dlc/solidity/next` | `withSolidity`, for Next with Turbopack | `solc`, `oxc-parser`, `@typescript-eslint/scope-manager` |
| `@morpho-org/viem-dlc/solidity/register` | The `node --import` hook, for scripts | `solc`, `oxc-parser`, `@typescript-eslint/scope-manager`, `oxc-resolver` |
| `viem-dlc-solidity` (command) | `check`, which compiles every lens under a directory | `solc`, `oxc-parser`, `@typescript-eslint/scope-manager`, `oxc-resolver` |
| `@morpho-org/viem-dlc/solidity/oxlint` | An Oxlint plugin: one rule that reports a call to a plain function in a lens body | `oxc-parser`, `@typescript-eslint/scope-manager`, `oxc-resolver` |
| `@morpho-org/viem-dlc/solidity/build` | The transform itself, for writing another integration | `solc`, `oxc-parser`, `@typescript-eslint/scope-manager` |

`solc`, `oxc-parser`, `@typescript-eslint/scope-manager` and `oxc-resolver` are optional peer
dependencies. Install them where lenses are built or tested, and nowhere else:

```bash
pnpm add -D solc@0.8.36 oxc-parser @typescript-eslint/scope-manager oxc-resolver
```

The first two rows are all that reaches production, and they import only `viem`.

### Integrations

Add one integration for each tool that loads lens code. A lens that no integration compiled throws
on first use and names them.

```ts
// vite.config.ts. vitest.config.ts and tsdown.config.ts take the same plugin.
import { defineConfig } from 'vite'
import { solidity } from '@morpho-org/viem-dlc/solidity/vite'

export default defineConfig({ plugins: [solidity()] })
```

```ts
// next.config.ts
import { withSolidity } from '@morpho-org/viem-dlc/solidity/next'

export default withSolidity({ /* the rest of the Next configuration */ })
```

```bash
node --import @morpho-org/viem-dlc/solidity/register script.ts
```

Every integration runs the same transform, and holds to the same rules:

- **A lens that does not compile fails the build or the test run**, never a request. solc's errors
  are reported at the TypeScript file, line and column, through the tool's own error output:

  ```
  src/lens.ts:41:17 - error: Type uint256 is not implicitly convertible to expected type uint128.
  ```

  A warning is printed the same way and does not stop the build. An error solc gives without a
  location, such as a setting it refuses, is reported at the lens.
- **An edit to any file a lens was built from recompiles it**: the lens's own module, the module of a
  helper or a constant it imports, the `package.json` such an import was resolved through, and
  `solidity.config.json`. That holds in watch mode (`next dev`, the Vite dev server, `vitest`,
  `tsdown --watch`, `node --watch`) and from one run to the next.
- **Modules are parsed and never run.** A lens reaches helpers, structs and constants in other
  modules through imports, re-exports, `export *` and namespace imports. The tool's own resolver
  finds each file, so a path alias such as `@/` works. Under `node --import` that resolver is Node's
  own; TypeScript's conventions and the `paths` of `tsconfig.json` apply only to an import Node
  cannot resolve. A name is read through `export *` only where one `export *` of the module offers
  it. Where two offer it the build stops, even if both lead to one declaration: export the name
  there by name, which comes before any `export *`. An `export *` of the package itself stops the
  build, with or without `as`, because it would pass `lens` on: a module re-exports the
  package's other names by name, as `export { pure, uint256 } from …`. A helper can also be read
  from the JavaScript that `tsc` emitted for it. Output that a bundler or a minifier has rewritten
  is not supported: it may be refused, or print different Solidity.
- **An import a lens reads through names one file.** The application imports the module a lens was
  compiled from only where the import names the same file under every condition, and whether the
  module is imported or required. So an import that a lens reaches a helper, a struct or a constant
  through is one of these, and anything else is an error at the import:
  - a relative path, which names the file the tool resolves it to;
  - a package name or a `#` import whose entry, in the package's `exports` or in the `imports` of
    the importing package, names one file under every condition except `types`. An entry such as
    `{ "types": "./index.d.ts", "import": "./index.js", "default": "./index.js" }` does;
    `{ "import": "./index.js", "require": "./index.cjs" }` does not, and neither does a package
    without `exports`. The error names the `package.json` and the entry;
  - any other name, which is an alias of the tool's such as `@/`, where it leads to a file of the
    importing module's own package. Another package is reached by its name.

  Under the Vite plugin, an import a lens reads through that carries a query or a fragment, such as
  `./label.ts?raw`, or that a plugin answers with a module of its own, is an error at the import:
  the application gets what a loader makes of it, not the module a lens would read.

  The rest of the application imports what it likes: only what a lens reads is held to this.
- **The module around a lens runs as it was written.** A lens is replaced with its compiled form,
  and what only its body used goes with it: its helpers, structs and constants, and the imports
  nothing else uses. A module that holds JSX keeps all of them. JSX is compiled to calls of a factory
  that a pragma or a compiler option names, and the build does not read which of the module's names
  that is. A struct class with a decorator stops the build, because removing the class would also
  remove what the decorator does.
- **No lens body reaches the output**, in a script or in a source map: a map embeds the module as it
  was rewritten. The Vite plugin holds to that for the modules it loads itself. A build stops at a
  lens in a module that was imported with a query or a fragment, such as `./lens.ts?v=2`, or that
  another plugin loaded: import a lens module by its path alone, and put `solidity()` before any
  plugin that loads source files. The dev server and Vitest ship no map, and compile such a module.
- **Nothing is written into the source tree.** The only files written are the tool's own output and
  the cache described below.

Next is supported with Turbopack. A webpack build of a configuration wrapped in `withSolidity` stops
with an error, and webpack, esbuild and Bun have no integration yet. A loader rule the configuration
already has for `*.{ts,tsx}` is kept, and runs after the lenses are compiled.

One limit comes from Next itself. With server fast refresh, `next dev` can keep serving the failure
of a lens that has since been repaired (seen with Next 16.4). Restart the server, or run
`next dev --no-server-fast-refresh`.

One comes from Node. It runs the resolve hook registered last first, so the hook of
`@morpho-org/viem-dlc/solidity/register` can put an import to the hooks registered before it and
not to one registered after it:

- Put `--import @morpho-org/viem-dlc/solidity/register` after every other `--import` that registers a
  resolve hook with `module.registerHooks`. A hook registered before it is followed, an alias
  included. While one registered after it exists, every import a lens reads through is an error
  that says so, because that hook could send the application's import to another file. Once it is
  deregistered, imports are read again.
- Hooks added with `module.register` are followed in either order.
- A resolve hook the build cannot see is not supported: one registered through a reference to
  `registerHooks` that was taken before the register module loaded. A lens may then read another
  file than the application imports.

### Publishing a library with lenses

An integration compiles the lenses of your own source and never those of an installed package. A
library therefore publishes its lenses compiled: build it with the plugin, and publish the output.

```ts
// tsdown.config.ts
import { defineConfig } from 'tsdown'
import { solidity } from '@morpho-org/viem-dlc/solidity/vite'

export default defineConfig({ entry: ['src/index.ts'], plugins: [solidity()] })
```

```jsonc
// package.json
{
  "exports": { ".": "./dist/index.mjs" },
  "files": ["dist"],
  "dependencies": { "@morpho-org/viem-dlc": "…" },
  "devDependencies": { "solc": "0.8.36", "oxc-parser": "…", "@typescript-eslint/scope-manager": "…" }
}
```

`dist` then holds each lens as its ABI and bytecode, with no lens source. Whoever installs the
library imports the lens and reads it, with no integration, no `solidity.config.json` and no
compiler. A package that publishes `lens({ … })` as written gives its users a
lens that throws on first use.

### `solidity.config.json`

One file per repository pins the compiler, so a lens compiles the same way in a build and in a test.
Each lens uses the nearest `solidity.config.json` above its file. The Vite dev server recompiles a
lens when a nearer one is added while it runs; restart any other watcher after adding one.

```json
{
  "solc": {
    "version": "0.8.36",
    "settings": { "optimizer": { "enabled": true, "runs": 200 } }
  }
}
```

- `solc.version` is an exact version. The installed `solc` package has to be that version; another
  one is an error, not a substitute.
- `solc.settings` is solc's standard-JSON `settings`, without `outputSelection`. It is optional.
- `solc.settings.evmVersion`, when it is given, is `byzantium` or later. A lens only reads because
  solc compiles every call it makes as a `STATICCALL`, and Byzantium is the first EVM version with
  one: for an older target solc compiles the same call as a `CALL`. A configuration that names
  `homestead`, `tangerineWhistle` or `spuriousDragon` is an error at the lens, before anything is
  compiled or read from the cache.

Compiled lenses are cached in `node_modules/.cache/viem-dlc-solidity`, beside the configuration
file, under a hash of the Solidity, the settings and the version. A lens found there needs no
compiler: with `solc` absent, a build succeeds on a warm cache, and on a cold one it fails and names
the lens.

### Checking from the command line

`viem-dlc-solidity check` compiles every lens under the given directories (the current one by
default) without a bundler and without running anything. It prints each error in tsc's format and
exits with 1 if any file failed. `--print` also prints the Solidity of each lens, for debugging.

```bash
pnpm exec viem-dlc-solidity check --print src
```

```
ok  QuoteLens  src/lens.ts  442 bytes
src/broken.ts:8:18 - error: Return argument type uint256 is not implicitly convertible to expected type (type of first return variable) uint128.
12 files scanned, 1 lenses compiled, 1 files failed
```

The command is optional: a build or a test run already compiles every lens it loads.

### Lint

A lens body calls `internal(…)` helpers, interface and library functions, and the package's
built-ins. A call to a plain function stops the build, at the function's declaration. The Oxlint rule
`viem-dlc/no-js-call-in-lens` reports the same call in the editor, on the line that makes it.

Install Oxlint and the optional peers the rule reads modules with. The rule is written against the
JS plugin API of Oxlint 1.95.0, which Oxlint still marks as alpha:

```bash
pnpm add -D oxlint oxc-parser @typescript-eslint/scope-manager oxc-resolver
```

```json
// .oxlintrc.json
{
  "jsPlugins": ["@morpho-org/viem-dlc/solidity/oxlint"],
  "rules": { "viem-dlc/no-js-call-in-lens": "error" }
}
```

```
  x viem-dlc(no-js-call-in-lens): "mulWad" is a plain JavaScript function, which a lens cannot call. Declare it with internal(…), or move its logic into the lens.
    ,-[src/lens.ts:9:12]
  8 |   toAssets(shares: uint256, price: uint256): uint256 {
  9 |     return mulWad(shares, price)
    :            ^^^^^^^^^^^^^^^^^^^^^
 10 |   },
    `----
```

What the rule checks:

- Every call in the body of a lens, where the callee is a name or `namespace.name`. A lens is what
  the build compiles; the bodies of `internal(…)` helpers and libraries are not read.
- The callee is followed through imports, `export { … } from` and `export *`, across files, as the
  build follows it. The files are read from disk and never run. Oxlint gives a JavaScript rule no
  types, and the rule uses none.
- A callee that leads to a function declaration, or to a variable holding a function written in
  place, is reported. Declare it with `internal(…)`, or move its logic into the lens.
- A callee the build cannot follow is reported too, with the build's reason: an import that names no
  file, a name a module does not export, a global such as `Math.max`.

The rule is optional. The build decides what a lens may call, with the same code, and refuses the
call with the rule off.

## Utilities

Exported from `@morpho-org/viem-dlc/utils`:

- `divideBlockRange` / `mergeBlockRanges` / `halveBlockRange` — block range manipulation
- `resolveBlockNumber` / `extractRangeFromFilter` / `isInBlockRange` — block number helpers
- `classifyBlockRangeError` — classify RPC errors as range-related, timeout-like, or neither
- `createCoalescingMutex` — per-resource leader/follower batching
- `createTokenBucket` / `createRateLimit` — rate limiting primitives
- `cyrb64Hash` — fast string hashing
- `stringify` / `parse` / `estimateUtf8Bytes` — JSON serialization with bigint support
- `pick` / `omit` — object helpers
- `measureUtf8Bytes` / `shardString` — string utilities

The envelope's codecs are exported separately, from `@morpho-org/viem-dlc/utils/deployless`, for
building fixtures and mocks: everything needed to read a chunk off a request the transports sent and
to answer it the way a node running the envelope would.

- `unwrapDeploylessFactoryCall` / `encodeEnvelopeArgs` / `envelopeConfig` / `deliveryParams` — the
  outbound request, both deliveries
- `decodeEnvelopeRevert`, `FACTORY_BYTECODE_REVERT`, `ENVELOPE_ADDRESS`, `OK_SENTINEL` and the other
  sentinels — what the envelope reverts with, and what identifies it
- `arrayifiedAbi` / `resolveArrayFunction` / `abiToArray` / `arrayToAbi` — the caller's array
- `arrayToWire` / `wireToArray` / `streamToPage` / `pageToStream` / `pageToAbi` — the envelope's wire
  and the page it reverts

The packer, the cost model and the FastLZ codec stay internal: their shapes follow the
implementation rather than the wire.
