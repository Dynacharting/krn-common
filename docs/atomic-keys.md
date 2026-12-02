# Atomic keys — bare vs `ob.*` (ENC-94, ENC-101)

GMA exposes two distinct atomic-key namespaces. Subscribers must
respect the **push-vs-pull asymmetry** between them, or they'll get
silence.

> **Background:**
> - The 2026-05-01 PoC subscribed to bare `bid` against
>   `feed-sim.v3m.xyz` (an ITCH 5.0 feed) and received zero updates,
>   while bare `lastPrice` worked. ENC-94 documented why.
> - The 2026-05-01 PoC then subscribed to `ob.best.bid.price` /
>   `ob.spread` directly and **also** received zero updates. ENC-101
>   diagnosed the cause: `ob::Provider` writes the AtomicStore on
>   book updates but does not call `Dispatcher::notifyListeners`,
>   so a `Listener` bound to `ob.*` registers and silently never
>   fires.
>
> Phase 1 of the ENC-101 fix (this doc + a construct-time reject
> in `nodes::Listener::Create`) makes the asymmetry explicit
> instead of silent.

## The split

| Namespace | Source | Path |
|---|---|---|
| **bare** (`lastPrice`, `bid`, `ask`, `spread`, `volume`, ...) | `MarketTickComputer::compute` (in the market connector) | **Push.** Fires only when the inbound tick payload carries the JSON field directly (driven by `MarketFieldMap.bidFields`/`askFields`/etc.). Pre-aggregated tick connectors carry it themselves; on an order-book feed (ITCH) `IngressApplier` adds the book's best `bid`/`ask` to each tick (ENC-1817), so they fire there too, and `spread` = `ask - bid` is stored. `timestamp` is populated on ITCH once the feed has sent its session date (ENC-1827), from that date + the wire time. A Listener on bare `spread` also triggers the FunctionMap builtin `spread`, which overwrites the stored quote spread unless `atomicKeyNamespaceByField` is on. Reaches subscribers via `Dispatcher::notifyListeners` from `MarketTA.cpp`. |
| **`ob.*`** (`ob.best.bid.price`, `ob.spread`, `ob.mid`, ...) | `ob::Provider` via `AtomicProviderRegistry::registerNamespace("ob", …)` | **Pull-only.** Always present in the AtomicStore when the market connector is wired and the order book has any state — but `ob::Provider` does **not** call `notifyListeners`. Reachable only via `AtomicAccessor` reading the store. |
| **injected raw** (any numeric field name on an inbound tick) | the inbound tick payload itself, written by `Dispatcher::onTick` (ENC-1007) | **Both.** Every numeric field of a tick is written into the AtomicStore under its own name, so it is readable via `AtomicAccessor`; if a Listener is bound to that field it is also pushed as before. |

The split is intentional. It preserves the distinction between "the
feed told us this value" (bare) and "we computed this from
order-book state" (`ob.*`). Conflating them would lose information
that matters when debugging data quality, and pushing every book
update through the dispatcher would amplify message rates beyond
the dispatcher's design budget.

### Injected (externally computed) series — ENC-1007

An "atomic" here is not a concurrency atomic: it is a value derived
from a live feed **outside** gma — a client bringing its own RSI
rather than having gma recompute it. Push a tick for any stream key
carrying any numeric field, and that field lands in the AtomicStore
under its own name.

Two consequences worth knowing:

- **No Listener is required.** An `Interval` + `AtomicAccessor` tree is
  a *pull* consumer that registers with nothing, so the value has to
  materialise in the store whether or not anything is subscribed —
  otherwise §8.1's "on an interval, grab that atomic value" is
  unreachable for injected series.
- **Derived values win a name clash** (default). Builtin atomics
  (`mean`, `sum`, `stddev`, …) live in a flat per-symbol namespace
  keyed by bare function name, so a raw field literally called `mean`
  collides with the builtin `mean`. The raw write happens *first*, so
  the derived value is the last writer and no existing binding changes
  meaning. ENC-1008 namespaces the two apart behind
  `atomicKeyNamespaceByField` — see
  [Derived-atomic key shape](#derived-atomic-key-shape--atomickeynamespacebyfield-enc-1008)
  below.

Admission is bounded by the same `maxSymbols` / `maxFieldsPerSymbol`
budget that bounds per-field history, so injection cannot grow the
store without limit. Once a cap is reached, **new** symbols/fields are
rejected; already-admitted ones keep updating.

## Derived-atomic key shape — `atomicKeyNamespaceByField` (ENC-1008)

`Dispatcher::computeAndStoreAtomics` recomputes the FunctionMap
builtins over **one field's** history and writes the result into the
AtomicStore. Which key it writes is switchable:

| `atomicKeyNamespaceByField` | Store key | Status |
|---|---|---|
| `false` | `<fn>` — bare, e.g. `mean` | **Default.** Pre-ENC-1008 behaviour. |
| `true` | `<field>.<fn>` — e.g. `alpha.mean` | Opt-in. |

### The defect the flag fixes

The bare key is **one slot per symbol per builtin**, shared by every
field of that symbol. With a symbol whose `alpha` and `beta` fields
both drive `mean`, the second field to tick overwrites the first and
that value is gone:

```
alpha history [10, 20]   -> mean  15   ─┐
                                        ├─ both write (SYM, "mean")
beta  history [100, 200] -> mean 150   ─┘   -> store holds 150; 15 is lost
```

Turn the flag on and they become `alpha.mean = 15` and
`beta.mean = 150`, which is the whole point of the ticket.

The single-primary-field assumption the old shape encoded was never an
external requirement — `docs/CODE_REVIEW_2026-06-26.md` §M9 records it
as a **CONFIRMED** defect whose two sanctioned fixes were "incorporate
`field` into the key, **or** document/enforce the single-field
assumption", and ENC-792 took the second branch. The flag exists
because the key is client-visible, not because flat is correct.

### Why it is a flag, and why it defaults off

The store key is a **client-supplied wire string**. `field` in a WS
subscribe request is read verbatim by `TreeBuilder` and used as both
the `Listener` subscription key (push) and the `AtomicAccessor` field
(pull). There is no version negotiation on it, so the shape cannot
simply change under existing clients.

### Exactly what changes when you flip it on

- **AtomicStore keys for derived builtins move** from `<fn>` to
  `<field>.<fn>`. This is the breaking half, and it has two shapes:

  - For the 53 builtin names nothing else writes, an
    **`AtomicAccessor` bound to the bare name stops resolving** — a
    loud failure.
  - For **`mean`, `median` and `spread`** the bare key does *not* go
    away, and that is worse. `MarketTickComputer` writes those three
    itself, over **price** history (`MarketTA.cpp` ~91-92 and ~391).
    Today the Dispatcher runs after the computers in `onTick`, so its
    builtin is the last writer and wins the key. With the flag on it
    vacates the key and MarketTA's value — *a different number, not a
    missing one* — is what a bare `mean` reads. Silent value change.

  For those three names the flag also **splits push from pull**: a
  Listener on bare `mean` still receives the Dispatcher's per-field
  mean, while an `AtomicAccessor` on bare `mean` reads MarketTA's price
  mean. Under the default they agree. Pinned by
  `AtomicKeyNamespaceTest.MarketTAKeepsTheBareKeyAliveWithADifferentValue`.
- **Listener push does not change.** A subscriber on the bare `mean`
  still receives every field's mean, exactly as before;
  `<field>.<fn>` becomes *additionally* subscribable and narrows to
  one field. The outbound WS surface carries no key string at all
  (`update` frames are `type` / request key / `streamKey` / `value`),
  so nothing on the response side needs migrating.
- **Only the Dispatcher's builtins move.** `MarketTickComputer`'s bare
  keys (`lastPrice`, `bid`, `sma_5`, its own `mean`/`median`, …),
  `ob.*` and the ENC-1007 raw injected fields are untouched in both
  states. One side effect worth knowing: with the flag on the
  Dispatcher vacates the bare `mean`/`median`/`spread` keys, so
  MarketTA's same-named values stop being contested in the store.
  MarketTA's own notify-suppression list (`_skipFields`) is unchanged.
- **Key cardinality grows.** Derived keys multiply by the number of
  listened fields, so `maxFieldsPerSymbol` / `AtomicStore::setCaps`
  budgets are consumed faster. Note the failure mode: past a cap
  `AtomicStore::set` silently drops **new** keys, so flipping this flag
  can stop some *other* producer's key being admitted at all.
- **Dotted keys meet the provider grammar.** `AtomicProviderRegistry`
  splits a key on its first `.` and treats the prefix as a provider
  namespace. A *present* `alpha.mean` is served from the store and
  never reaches that path, but a *missing* one will probe for a
  provider named `alpha`. Harmless today — `ob` is the only registered
  provider namespace (`MarketConnector.cpp`); `synthetic.*` is a plain
  store-key prefix with no provider behind it. But do not register a
  provider namespace that collides with a field name.
- **A field named after an existing dotted prefix can collide.** The
  new key is a plain `field + "." + fn` concatenation, so a tick field
  literally called `ob` driving the builtin `spread` writes
  `ob.spread` — the key `ob::Provider` owns — and a field called
  `synthetic` driving `sin` writes `synthetic.sin`, the
  `SyntheticConnector`'s. Nothing rejects either:
  `nodes::Listener::Create` only refuses fields with a literal `ob.`
  prefix, and bare `ob` is two characters. `AtomicAccessor` checks the
  store *before* falling back to the provider registry, so the written
  key wins and the real order-book value is silently shadowed — while
  the namespaced key itself is not Listener-subscribable, because
  `ob.*` is rejected. Narrow and opt-in-only, but a genuine new
  silent-overwrite path: **do not name a tick field `ob` or
  `synthetic` with this flag on.**

### Migration checklist before flipping it on

Anything that names a bare builtin as a `field` must move to
`<field>.<fn>`:

- checked-in WS corpora — `tools/nl-tree/corpus_ws_messages.json`,
  `tools/nl-tree/corpus.json`, `tests/treebuilder/corpus_requests.json`
  (`"field": "mean"` / `"median"` inside `AtomicAccessor` nodes);
- `tools/nl-tree/schema.py`'s "Available atomic fields" list, which is
  what the NL tool generates client trees from;
- **saved pipelines in the forum DB**, which are stored client JSON and
  cannot be migrated from this repo.

Note that the corpora's `mean`/`median` are `MarketTickComputer` keys,
which do **not** move — check each one against its actual producer
rather than renaming on sight.

## Push vs pull — the rule

| You want to ... | Do this |
|---|---|
| Subscribe directly to a bare key (Listener-on-`field`) | ✅ `{ "streamKey": "...", "field": "lastPrice" }` |
| Subscribe directly to an `ob.*` key (Listener-on-`field`) | ❌ **Rejected at construct time.** The reject lands as a `{"type":"error","where":"build","message":"listener: field '...' is pipeline-only — see docs/atomic-keys.md..."}` WS frame. |
| Surface an `ob.*` value into a chart / responder | ✅ Use the **canonical pattern** — a Listener on a bare key as a clock + `AtomicAccessor` reading the `ob.*` value from the store. See below. |

A `Listener` bound to an `ob.*` field would silently fail today's
ENC-101 repro, so the construct-time reject (in
`nodes::Listener::Create`, since 2026-05-06) is strictly louder than
the prior silent failure.

## Canonical `ob.*`-in-a-chart pattern

The Listener acts as a **clock**: every bare-key tick triggers
downstream nodes. The `AtomicAccessor` ignores the trigger's value
and reads the named `ob.*` key from the `AtomicStore`. The result
flows to the responder.

```
Listener(NEXO.lastPrice)  →  AtomicAccessor(NEXO.ob.best.bid.price)  →  Responder
                ▲                              ▲
                │                              │
        fires on each NEXO trade        on each fire, reads
        event from MarketTA             the latest ob.best.bid.price
                                        from AtomicStore
```

The cadence of updates equals the cadence of the chosen clock.
`lastPrice` (a bare key, push-fed by the trade-event path) is the
default clock for "I want updates as fast as trades happen". For a
slower clock, swap in an `Interval` source (e.g. every 250ms) — see
`buildSimple()` in `src/core/TreeBuilder.cpp` for the
Interval-driven shape.

### Worked WS subscribe — NEXO best-bid price

```jsonc
{
  "type": "subscribe",
  "requests": [
    {
      "key": 1,
      "streamKey": "NEXO",
      "field": "lastPrice",
      "node": {
        "type": "AtomicAccessor",
        "streamKey": "NEXO",
        "field": "ob.best.bid.price"
      }
    }
  ]
}
```

The Listener registers on `(NEXO, lastPrice)`. On each trade event
the AtomicAccessor reads the current `(NEXO, ob.best.bid.price)`
from the store and forwards a `StreamValue` containing the
top-of-book bid. The WS responder emits an `update` frame:

```jsonc
{ "type": "update", "key": 1, "streamKey": "NEXO", "value": 24.83 }
```

### Worked WS subscribe — NEXO bid-ask spread (composed)

For derived values, chain a `Worker` after a multi-input
aggregation. The TreeBuilder's `pipeline` array form expresses this:

```jsonc
{
  "type": "subscribe",
  "requests": [
    {
      "key": 1,
      "streamKey": "NEXO",
      "field": "lastPrice",
      "pipeline": [
        { "type": "AtomicAccessor", "streamKey": "NEXO", "field": "ob.best.bid.price" },
        { "type": "Worker", "fn": "diff" }
      ]
    }
  ]
}
```

(Production charts that need both bid and ask will use a
two-AtomicAccessor + Aggregate(arity=2) + Worker(spread) shape;
see `forum/db/seed/seed.go`'s `NEXO bid-ask spread` pipeline.)

### Subscribe request key — int vs string (`RequestKey`)

Each subscribe request must carry a per-request identifier. The
wire accepts three input forms — `key:<int>`, `id:<int>` (legacy
fallback), or `id:"<string>"`. Outbound `subscribed` ack frames and
`update` frames mirror the input type via two distinct field
names: `key:<int>` for int-keyed subs, `requestId:"<string>"` for
string-keyed subs. Supplying both `key` and `id` on the same
request is a protocol error, as is mixing `keys:[int,...]` and
`ids:[string,...]` on a single `cancel` payload.

Internal routing — Dispatcher, AtomicStore, TreeBuilder, Listener —
stays key-type-agnostic: subscribers route on `(streamKey, field)`,
not on the request id. The variant lives at the wire boundary
(`krn::server::RequestKey` in `include/krn/server/RequestKey.hpp`).

```jsonc
// int-keyed subscribe (smoke.js, int-native consumers)
{ "type": "subscribe", "requests": [ { "key": 1, "streamKey": "NEXO", "field": "lastPrice" } ] }
// → { "type": "update", "key": 1, "streamKey": "NEXO", "value": 24.83 }

// string-id subscribe (embassy, saved-scene consumers)
{ "type": "subscribe", "requests": [ { "id": "r-NEXO-open", "streamKey": "NEXO", "field": "lastPrice" } ] }
// → { "type": "update", "requestId": "r-NEXO-open", "streamKey": "NEXO", "value": 24.83 }
```

## Decision rule

| Your feed source emits ... | Subscribe via |
|---|---|
| Pre-aggregated ticks with explicit `bid`/`ask`/`lastPrice` JSON fields | **Listener** on the **bare** field |
| Raw L2/L3 messages (ITCH, FIX, OUCH) | **Listener** on a bare clock (`lastPrice` is the default) + an `AtomicAccessor` pipeline node naming the `ob.*` field |
| Both | bare directly for the tick fields, canonical pattern for `ob.*` depth-derived metrics |

Never name the same conceptual value via both paths in one
subscription — they may disagree, and the disagreement is meaningful
(your tick was stale or your book is stale).

## Bare-key vocabulary

Tick fields written by `MarketTickComputer` when the tick payload
contains them under a name listed in `MarketFieldMap`:

- `lastPrice`, `openPrice`, `highPrice`, `lowPrice`, `prevClose`
- `bid`, `ask`, `spread`
- `volume`, `obv`, `vwap`
- `mean`, `median`
- `timestamp`

TA indicators computed by `MarketTickComputer` from price/volume
history (parameters from `Config.ta*`):

- `sma_<n>` (e.g. `sma_5`, `sma_20`)
- `ema_<n>` (e.g. `ema_12`, `ema_26`)
- `rsi_<n>` (e.g. `rsi_14`)
- `atr_<n>`, `momentum_<n>`, `roc_<n>`, `volume_avg_<n>`
- `macd_line`, `macd_signal`, `macd_histogram` (underscored — the engine
  emits no dotted `macd.*` keys)
- `bollinger_upper`, `bollinger_lower` (only these two — the engine emits
  no `bollinger_middle`/`bollinger_width` and no `bb.*` keys)
- `volatility_rank`

Not every bare key pushes to a Listener. `Dispatcher::onTick` notifies a
Listener for a numeric **payload member** of that name, and `MarketTA` notifies
the TA results above. So `lastPrice`, `volume`, `bid` and `ask` push (on ITCH,
`bid`/`ask` are put on the tick by `IngressApplier`, ENC-1817). `spread` is not
a payload member: a Listener on bare `spread` receives the FunctionMap builtin
`spread` over the symbol's other subscribed fields, not `ask - bid`, and makes
that builtin overwrite the stored quote spread unless `atomicKeyNamespaceByField`
is on. Read the quote spread with an `AtomicAccessor` on `spread` (clocked by
`lastPrice`) instead.

## `ob.*` vocabulary

Top-of-book and book-derived metrics from `ob::Provider`. Canonical
list (transcribed from
`connectors/market/include/krn/ob/ObKeysCatalog.hpp`):

- `ob.best.bid.price`, `ob.best.bid.size`
- `ob.best.ask.price`, `ob.best.ask.size`
- `ob.spread`, `ob.mid`
- `ob.cum.bid.levels.10.size`
- `ob.cum.ask.levels.10.size`
- `ob.imbalance.levels.1-10`
- `ob.vwap.bid.levels.1-10`
- `ob.vwap.ask.levels.1-10`
- `ob.meta.seq`, `ob.meta.is_stale`

All `ob.*` keys are **pipeline-only** (never Listener-subscribable).
The construct-time reject in `nodes::Listener::Create` rejects any
field whose first three characters are `o`, `b`, `.`.

> **Keep in sync with `ObKeysCatalog.hpp`.** This page is hand-
> transcribed; if you add an `ob.*` key, update both. A regen tool
> would be welcome but isn't shipped.

## `flow.*` vocabulary

Order-flow features from the market plugin's `flow` component (ENC-1646,
workspace `specs/2026-11-17-order-flow-pipelines/SPEC.md` D4–D6). It observes
every book event the ingress actually applied (`IngressApplier` →
`IFlowObserver`), so `flow.*` exists only for symbols fed per-order (ITCH,
FeedServer `ob` lines) — never for pre-aggregated tick connectors.

`flow` is **not** pipeline-only: a `Listener` on any `flow.*` key is accepted.
That makes the split below load-bearing, because a Listener on an
AtomicAccessor-only key registers and **never fires** (the ENC-1575 hazard):

- **pushed** — a per-event increment, delivered with
  `Dispatcher::notifyListeners` and only when non-zero — except a pushed
  *level* (`flow.fleeting.ratio`, `flow.large.lifetime_ms`), which is
  notified at zero too, because `0` is a value it can take. Never written to
  the AtomicStore, so an `AtomicAccessor` on it reads nothing. Subscribe with
  a Listener.
- **AtomicAccessor-only** — cumulative or instantaneous state, written with
  `AtomicStore::set` and never notified. Read it with an `AtomicAccessor`
  behind a clock (the canonical pattern above).

| Key | Publication | Meaning |
|---|---|---|
| `flow.ofi` | pushed | P0 order-flow imbalance of one event, Cont–Kukanov–Stoikov (2014) from the top of book before/after it: `1{Pb'≥Pb}qb' − 1{Pb'≤Pb}qb − 1{Pa'≤Pa}qa' + 1{Pa'≥Pa}qa` (prices in ticks). An absent side takes the CKS limiting case — an absent bid is `−∞`, an absent ask `+∞` — so emptying the last bid is `−qb`, a bid appearing `+qb'`, emptying the ask `+qa`, an ask appearing `−qa'` (deleting the last bid of 100 is OFI −100, as P1 counts 100 cancelled). |
| `flow.ofi.cum` | AtomicAccessor-only | running sum of `flow.ofi` for the symbol (kept across book resets) |
| `flow.touch.bid.filled` | pushed | P1: shares executed off the best bid (the touch *before* the event), incl. unattributed executions |
| `flow.touch.bid.cancelled` | pushed | P1: shares pulled off the best bid — cancels; an ITCH `U`'s delete half (a replace is a cancel plus a new order, as Databento normalizes it — so a same-price `U` reads as the cancel, then an ordinary add against the touch the cancel left); an MBO modify (`update` `Replace`, same id) per SPEC D12 — a same-price shrink is a partial cancel and counts only the shares removed, a size-up or a price change is pull + re-post and counts the old size; and the old order of a duplicate-id add (the book deletes it, then adds the new one) |
| `flow.touch.bid.added` | pushed | P1: shares added at the best-bid price (an ITCH `U`'s add half is an ordinary add, judged against the touch its delete half left; the new size of an MBO modify that sizes up or reprices — its re-post, judged like a `U`'s add half against the touch the pull left; a shrinking modify adds nothing); an add at a better price, or into an emptied side, opens a new level and does not count |
| `flow.touch.ask.filled` | pushed | as `bid.filled`, best ask |
| `flow.touch.ask.cancelled` | pushed | as `bid.cancelled`, best ask |
| `flow.touch.ask.added` | pushed | as `bid.added`, best ask |
| `flow.sweep.levels` | pushed | P2: distinct prices one sweep executed at (≥ `flow.sweep.minLevels`). A sweep is the executions of one symbol sharing one exchange `tsNs` and one resting side; it publishes once, when that run closes — on the first later-`tsNs` event of any symbol (event time only, no timer: ENC-1767; `flow.sweep.closeMs` is deprecated: accepted, warned once, no effect). All five `flow.sweep.*` keys are pushed by the same close, so a bucket's `last` of each pairs up |
| `flow.sweep.notional` | pushed | P2: Σ shares × price over the sweep's executions (`bookNeutral` prints — displayed `E` or hidden `P` — are not counted and do not break the run) |
| `flow.sweep.px` | pushed | P2: price of the sweep's last execution — the deepest level it reached |
| `flow.sweep.side` | pushed | P2: `+1` buy aggressor (resting asks taken), `−1` sell aggressor (resting bids taken). Both sides at one `tsNs` are two separate runs. Never `0`, and pushed *after* `px` and `notional` within one close (order: levels, notional, px, side, count) — a `Pack{v, side}` headed by `side` sees the current `px`/`notional` |
| `flow.sweep.count` | pushed | P2: `1` per sweep (bucket it with `sum`). On an untimed event (`flow.meta.ts_source = 1`, a data gap; there is no receive-clock fallback since ENC-1767) there is no shared instant, so every execution is its own one-level run and no sweep is reported unless `minLevels` is 1 |
| `flow.meta.ts_source` | AtomicAccessor-only | time source of the last event: `0` exchange `tsNs`, `1` untimed event, a data gap (D6; no receive-clock fallback since ENC-1767) |
| `flow.meta.unattributed` | AtomicAccessor-only | count of unattributed executions (a non-`bookNeutral` trade that consumed the book with no per-order event, e.g. FeedServer `ob trade`) |
| `flow.meta.unknown_order` | AtomicAccessor-only | count of update/delete events (and duplicate-id adds) on orders the flow shadow never saw added (resting before connect or snapshot). An unattributed trade does not forget orders: the shadow consumes its per-level FIFO by quantity, as the book does |
| `flow.meta.unknown_cause` | AtomicAccessor-only | count of update/delete events with no mutation cause; they count in neither `filled` nor `cancelled` |
| `flow.meta.shadow_orders` | AtomicAccessor-only | the flow shadow's resting-order count after the last event |
| `flow.meta.reordered` | AtomicAccessor-only | count of events observed out of mutation order (older `TobChange::mutationSeq` than one already seen for the symbol). Non-zero means two ingress strands feed the symbol; see below |
| `flow.absorb.bid.volume` | pushed | P3 absorption at the best bid: executed volume `E` of the level's tenure (the run of events while that price is the best bid *before* the event), published once per tenure on the event that brings `E ≥ flow.absorb.minRatio × D0` while the level still holds (or, if the level emptied as it crossed, on the add that re-establishes it within its grace — see `refill.bid`). `E` = `Execution`s at the touch + unattributed executions' touch decrease + hidden prints (`bookNeutral`, no `restingOrderId`) at the touch price; a displayed execution's own print is not counted again. A hidden print's side is its price (best-bid price → bid), the aggressor only for a locked book |
| `flow.absorb.bid.ratio` | pushed | P3: `E / D0` on the same event, `D0` = the level's displayed size when its tenure began |
| `flow.absorb.bid.px` | pushed | P3: the level's price on the same event |
| `flow.absorb.ask.volume` | pushed | as `absorb.bid.volume`, best ask |
| `flow.absorb.ask.ratio` | pushed | as `absorb.bid.ratio`, best ask |
| `flow.absorb.ask.px` | pushed | as `absorb.bid.px`, best ask |
| `flow.refill.bid` | pushed | P3 refill: shares of one add (an ITCH `U`'s add half included — it is a new order — and the re-post of an MBO modify that sizes up or reprices, SPEC D12; but not a duplicate-id add) at the best-bid price within `flow.refill.windowNs` (inclusive) of the tenure's latest per-order `Execution` there; unattributed executions and hidden prints open no window. **Grace:** a level that empties (or is moved off) and is re-established at the same price within `windowNs` of its tenure's last per-order execution keeps its tenure — `E` and `D0` carry, and the re-establishing add is refill (a lone reserve order reloading); a later return, a return at another price, or a better touch in front ends the tenure |
| `flow.refill.ask` | pushed | as `refill.bid`, best ask |
| `flow.fleeting.adds` | pushed | P4: `1` per new order. Every add is a new order, the add half of an ITCH `U` included — a replace is a cancel plus a new order, as Databento normalizes it (`replacesOrderId` is not read). So is the re-post of an MBO modify (`update` `Replace`, same id) that sizes up or changes price (SPEC D12); its age starts at the modify. A same-price shrink is not |
| `flow.fleeting.cancelled` | pushed | P4: `1` per fleeting order — at most once per order id, at its first pull while younger than `flow.fleeting.maxAgeNs` (default 50 ms, strict `<`; age from that order's own add). Pulls: delete `Cancel`/`Replace` (an ITCH `U`'s delete half, judged on the old order's age), update `Cancel`/`Replace` to 0, an MBO modify that sizes up or changes price (pull + re-post, SPEC D12 — judged on the old order's age), the order displaced by a duplicate-id add. Not: partial cancels (a same-price shrinking modify included), executions, cause `Unknown`, orders resting before connect |
| `flow.fleeting.ratio` | pushed | P4: fleeting orders ÷ adds over the last `flow.fleeting.window` adds (default 500; fewer during warm-up), always in **[0, 1]**: a fleeting order is charged to the slot of its own add. Published on **every** add **including `0`** — a level, so take a bucket's `last` |
| `flow.large.filled` | pushed | P5: at a large order's end, its shares executed over its life. An ITCH `U` ends the old order (as a cancel) and starts a new one, and so does an MBO modify that sizes up or changes price (pull + re-post, SPEC D12); a same-price shrinking modify is a partial cancel and the order lives on. So `large.filled + large.cancelled` = the order's size at its add (or re-post) (a removal with cause `Unknown` claims its remainder for neither) |
| `flow.large.cancelled` | pushed | P5: at a large order's end, its shares pulled over its life (partial cancels — a same-price shrinking MBO modify included — and the removed remainder, incl. an ITCH `U`'s delete half or a re-posting modify) |
| `flow.large.lifetime_ms` | pushed | P5: at a large order's end, end time − its add time, in ms; published **including `0`** (a level). Large = add size ≥ `max(flow.large.minShares, flow.large.mult × median of the last 1000 add sizes, an ITCH `U`'s add half and a D12 re-post included)` (5000, 10×; only `minShares` until 1000 adds are seen) |
| `flow.large.end.fill` | pushed | P5: `1` when a large order's final removal was an execution (incl. the FIFO consumption of an unattributed trade) |
| `flow.large.end.cancel` | pushed | P5: `1` when a large order's final removal was a pull (cancel, an ITCH `U`'s delete half, an MBO modify that sizes up or changes price, or a duplicate-id add that displaced it). The `U`'s new id, and a modify's re-post, is judged on its own size. A removal with cause `Unknown` publishes neither end flag |
| `flow.large.active` | AtomicAccessor-only | P5: live large orders for the symbol. A large order an unattributed trade fills completely ends as `end.fill` (the shadow consumes its level FIFO); one lost to a book reset leaves this count without an end publication |

**Exact flow requires one ingress strand per symbol.** Flow observers run
after the book's lock is released, so two ingress sources (two FeedServer
sessions, or a WsFeedClient and a FeedServer) feeding one symbol can be
observed out of mutation order. Every observation carries the symbol's
mutation sequence, stamped under the book's lock; the component counts an
older one in `flow.meta.reordered`, never rolls an order's shadow state back,
and never keeps a shadow entry for an order whose terminal event it saw before
its add. Per-event values (`flow.ofi`, `flow.touch.*`) stay correct per event,
but sequence-sensitive state (queue position, order lifecycles) is then
approximate.

**Per-bucket series are a request tree**, not a key: `Listener flow.X` →
`TumblingWindow{periodMs}` → `VectorReducer sum` (or `last`/`max`/`count`).
Put any `Filter` *after* the `VectorReducer` — on the vector it sees
`value=0` and drops every bucket. Empty buckets are not emitted, so these
series are sparse; `bucketStartMs` survives `VectorReducer`, `Filter` and
`Expr`.

```jsonc
{"type":"subscribe","requests":[{"key":1,"streamKey":"NEXO",
  "field":"flow.touch.bid.cancelled",
  "pipeline":[{"type":"TumblingWindow","periodMs":1000},
              {"type":"VectorReducer","fn":"sum"}]}]}
```

**Budget.** The vocabulary (≤ 60 keys when P2–P5 land) counts against
`AtomicStore`'s per-symbol field cap (`maxFieldsPerSymbol`); past the cap a
*new* field is silently dropped, so size the cap for the AtomicAccessor-only
keys. Pushed keys never enter the store.

**Configuration** is the `flow.*` config namespace (D7), read once at
connector start: `flow.enabled` (default `true`; `false` removes the observer,
so the ingress computes no top-of-book change at all), `flow.sweep.minLevels`,
`flow.sweep.closeMs`, `flow.refill.windowNs`, `flow.absorb.minRatio`,
`flow.fleeting.maxAgeNs`, `flow.fleeting.window`, `flow.large.minShares`,
`flow.large.mult`. A misspelt `flow.` key is left unclaimed, so the engine
warns about it.

> **Keep in sync with the code.** Every row here is checked against the
> component's declared keys by `tests/flow/FlowVocabularyTest.cpp`, and every
> **pushed** row is checked to be notified by
> `tests/flow/FlowPushedKeysTest.cpp`. An operator that adds a key adds its
> row here and a frame to that test's scenario.

## Example: PoC against `feed-sim.v3m.xyz`

```ini
# krn.conf — ITCH source, so use the canonical pattern for ob.*
ingress.0.kind = market.feedserver
ingress.0.port = 9001
ingress.1.kind = market.wsclient
ingress.1.url  = wss://feed-sim.v3m.xyz/feed
ingress.1.adapter = itch
ingress.1.symbols = NEXO,VALT,RAYM,STRT,DRRB
```

```jsonc
// WS subscribe — pick the right path per field
{
  "type": "subscribe",
  "requests": [
    // bare keys: subscribe directly
    {"key": 1, "streamKey": "NEXO", "field": "lastPrice"},
    {"key": 2, "streamKey": "NEXO", "field": "sma_5"},

    // ob.* keys: canonical pattern (clock + AtomicAccessor)
    {
      "key": 3,
      "streamKey": "NEXO",
      "field": "lastPrice",
      "node": {
        "type": "AtomicAccessor",
        "streamKey": "NEXO",
        "field": "ob.best.bid.price"
      }
    },

    // The pre-ENC-101 anti-pattern — DON'T do this. It now fails
    // at construct time with a `where=build, pipeline-only` error.
    // {"key": 4, "streamKey": "NEXO", "field": "ob.best.bid.price"}
  ]
}
```

Keys 1, 2, 3 all return value updates. The commented-out anti-pattern
would have silently registered a Listener that never fires; since
the ENC-101 fix it returns an immediate error frame and is never
created.

## Reproducing ENC-101's regression

ENC-101's original PoC ran for 15 seconds against
`feed-sim.v3m.xyz`'s ITCH stream subscribing to
`ob.best.bid.price` / `ob.best.ask.price` / `ob.spread` for
NEXO+VALT and observed **0 updates**, while bare `lastPrice` and
`sma_5` on the same connection received 170 events (all from the
trade-event push path in `MarketTA.cpp:400`). The cause was the
silent push-vs-pull asymmetry this doc now spells out.

The empirical proof of the fix is in
`tests/integration/Enc101CanonicalPatternTest.cpp`. It drives the
full canonical-pattern topology
(`Listener("NEXO","lastPrice") → AtomicAccessor("NEXO","ob.best.bid.price") → terminal`)
using the same primitives the production push path uses —
`Dispatcher::notifyListeners` for the trade-event push,
`AtomicStore::set` for what `ob::Provider` writes on book updates —
so the proof runs deterministically without needing live feed-sim.

Run:

```sh
cd GMA_V3
mkdir -p build && cd build
cmake .. -DKRN_BUILD_TESTS=ON
cmake --build . -j --target krn_tests
./krn_tests --gtest_filter='Enc101CanonicalPatternTest.*'
```

Expected:

```
[ RUN      ] Enc101CanonicalPatternTest.ListenerClockPlusAtomicAccessorEmitsObValues
[       OK ] (3 terminal hits — ENC-101 saw 0 here)
[ RUN      ] Enc101CanonicalPatternTest.ListenerOnObFailsAtConstructTime
[       OK ] (the old anti-pattern is rejected with `pipeline-only`)
```

The `ListenerClockPlusAtomicAccessorEmitsObValues` case fires three
synthetic trade events through `Dispatcher::notifyListeners` and
asserts the terminal received **3** values, all carrying a real
`ob.best.bid.price` from the store. ENC-101's original baseline at
the same scope was **0**.

### Live feed-sim run (optional)

When feed-sim is reachable, the same pattern works end-to-end on a
real WebSocket connection. Stand up `krn_server` configured for the
ITCH ingress (see `krn.conf` example near the top of this doc),
then a small WS client posts the canonical request:

```python
import asyncio, json, websockets

REQUEST = {
    "type": "subscribe",
    "requests": [{
        "key": 1,
        "streamKey": "NEXO",
        "field": "lastPrice",
        "node": {
            "type": "AtomicAccessor",
            "streamKey": "NEXO",
            "field": "ob.best.bid.price",
        },
    }],
}

async def main(duration_s: float = 15.0) -> int:
    n = 0
    async with websockets.connect("ws://localhost:4000") as ws:
        await ws.send(json.dumps(REQUEST))
        try:
            async with asyncio.timeout(duration_s):
                async for msg in ws:
                    frame = json.loads(msg)
                    if frame.get("type") == "update":
                        n += 1
        except asyncio.TimeoutError:
            pass
    return n

if __name__ == "__main__":
    count = asyncio.run(main())
    print(f"{count} update(s) in 15s")
    assert count >= 1, "ENC-101 baseline was 0; canonical pattern must produce ≥1"
```

ENC-101's pre-fix repro: 0 updates in 15s. Post-fix: should track
the trade-event cadence on NEXO (typically dozens to hundreds in
that window).
