# Feed Adapters

GMA's feed ingestion is source-agnostic. External data sources (NASDAQ ITCH, Coinbase, FIX, custom JSON, etc.) are supported through pluggable **feed adapters** that translate vendor-specific wire formats into canonical `FeedEvent` types.

## Architecture

```
External Feed (WebSocket/TCP)
        │
        ▼
   ┌─────────────┐
   │ WsFeedClient │  ← transport only (connect, reconnect, TLS, read loop)
   └──────┬──────┘
          │ raw message string
          ▼
   ┌─────────────┐
   │ IFeedAdapter │  ← protocol translation (ITCH, Coinbase, etc.)
   │  translate() │
   └──────┬──────┘
          │ vector<FeedEvent>
          ▼
   ┌──────────────────────┐
   │ IngressApplier.apply │  ← seq gate, then routes events to the engine
   └──────────────────────┘    `Dispatcher` + `OrderBookManager`, then IFlowObservers
```

> **Paths moved (ENC-31/ENC-35).** Feed code is **connector-owned**: it lives
> under `connectors/market/{include,src}/krn/...`, not at engine level. There is
> **no `MarketDispatcher`** — `feed::IngressApplier` (`krn/feed/IngressApplier.hpp`,
> ENC-1645) writes order-book events into `OrderBookManager` and tick events into
> the engine `Dispatcher` (`Dispatcher::onTick`), which runs the
> `MarketTickComputer`. `WsFeedClient` and `FeedServer` (after translating its
> JSON `ob` lines with `feed::translateObJson`) both route through it.
>
> **Flow observers.** For every book event the manager actually applied (the
> mutator returned true), the applier calls each `feed::IFlowObserver` registered
> on `MarketConnector::flowObservers()` with the event, the top of book before and
> after it (`TobChange`, read under the manager's per-symbol lock) and an
> `unattributed` flag (a non-`bookNeutral` trade that consumed the book through
> `applyTrade`). `bookNeutral` prints are observed with `pre == post` — for an
> ITCH E print that is the **post-fill** book, so the touch a fill hit is the
> preceding `Execution`'s `tob.pre`. A print with `restingOrderId` set is a
> displayed execution, unset a hidden (P) print. Nothing is observed for a
> seq-dropped frame, a stale-gated, malformed or unknown-order event, or an
> orphaned execution print (its `Execution` mutation earlier in the frame was
> rejected; counted in `feed.flow_orphan_exec`), and observers run after the
> mutator returns, never inside a `subscribeDeltas` handler. A
> `subscribeDeltas` handler may call `OrderBookManager::topOfBook` (it reads
> under the lock the publish already holds); a same-symbol mutation from a
> handler throws `std::logic_error` instead of deadlocking.

`WsFeedClient` handles connection management. The adapter handles protocol logic. Neither knows about the other's internals.

## FeedEvent Types

Every adapter produces a sequence of these canonical events per raw message:

| Event | Purpose | Key fields |
|-------|---------|------------|
| `TickEvent` | Market data tick for TA computation | `symbol`, `payload` (JSON DOM) |
| `ObAddEvent` | Add an order to the book | `symbol`, `orderId`, `side`, `price`, `size`, `tsNs`, `replacesOrderId?` |
| `ObUpdateEvent` | Update an existing order | `symbol`, `orderId`, `newPrice?`, `newSize?`, `cause`, `tsNs` |
| `ObDeleteEvent` | Remove an order from the book | `symbol`, `orderId`, `cause`, `tsNs` |
| `ObTradeEvent` | A trade executed on the venue | `symbol`, `price`, `size`, `aggressor`, `timestampNs`, `restingOrderId?`, `matchNumber?` |
| `ObTickSizeEvent` | Set tick size for a symbol | `symbol`, `tickSize` |
| `ObResetEvent` | Reset/new epoch for a symbol's book; `emptyBook` = the data says it is empty (a replayed Clear) | `symbol`, `epoch`, `emptyBook`, `tsNs` |

Defined in `connectors/market/include/krn/feed/FeedEvent.hpp`. `cause` is a
`MutationCause` (`Unknown`, `Execution`, `Cancel`, `Replace`); `tsNs` /
`timestampNs` are exchange time in ns since the Unix epoch (0 = unknown). See
`writing-adapters.md` for the ITCH mapping of these order-flow fields.

## Field mapping (`MarketFieldMap`)

`krn::market::MarketFieldMap` (in
`connectors/market/include/krn/market/MarketFieldMap.hpp`) configures how the
`MarketTickComputer` extracts price/volume/bid/ask/timestamp from tick payloads.
Each field list is tried in order; the first match wins.

```cpp
struct MarketFieldMap {
    std::string name = "default";
    std::vector<std::string> priceFields  = {"lastPrice", "price", "last", "px"};
    std::vector<std::string> volumeFields = {"volume", "vol", "qty", "size"};
    std::vector<std::string> bidFields = {"bid"};
    std::vector<std::string> askFields = {"ask"};
    std::string timestampField;                // empty = not extracted
    bool taEnabled = true;                     // false = skip SMA/EMA/RSI/etc.
};
```

> **ENC-1817: bid / ask on an L3 (order-book) feed.** No ITCH message carries
> a top-of-book field, so `IngressApplier` adds the reconstructed book's best
> bid and ask to each tick as `bid` / `ask` before dispatch, which the default
> aliases above then pick up. The book already reflects the message that
> produced the tick; both sides are read under the symbol's lock. A side never
> reported for the symbol adds nothing, so the atomic stays absent rather than
> 0. A side that was reported and then empties, or whose book goes stale
> (gap-gated), is added as NaN, and so `spread` is NaN too: AtomicStore cannot
> unset a key, NaN is the connector's "unknown" (as for `ob.*`), and clients
> receive it as JSON `null`. A payload that already reports `bid` / `ask` is
> left alone. `MarketTickComputer`
> writes `bid` / `ask` / `spread` on presence, never on `> 0`: 0 is a price.
> `timestamp` is the tick's event time (`Event::eventTimeNs`) when the ingress
> supplied one, else `timestampField` from the payload. On the ITCH path it is
> the feed's session date + the message's since-midnight time, and absent
> until the feed has sent a date (ENC-1827; see `writing-adapters.md`, *ITCH
> session date and time zone*).

> **ENC-35:** this replaced the old engine-level `krn::SourceProfile` /
> `Config::sourceProfile` member. The engine no longer knows about
> market-flavored fields — the market connector owns the struct and populates it
> from the `market.source.*` config namespace through `ConfigNamespaceRegistry`.

### Example: Coinbase

A Coinbase feed sends `"price"` and `"last_size"` instead of `"lastPrice"` and
`"volume"`. Configure it under the `market.source.*` namespace (the bare
`source.*` prefix still works as a one-release deprecation alias):

```ini
market.source.name = coinbase
market.source.priceFields = price
market.source.volumeFields = last_size,size
```

No code changes required — just config.

## Writing a New Adapter

Implement `IFeedAdapter::translate()`:

```cpp
// connectors/market/include/krn/feed/CoinbaseAdapter.hpp
#pragma once
#include "krn/feed/IFeedAdapter.hpp"

namespace krn::feed {

class CoinbaseAdapter : public IFeedAdapter {
public:
    std::vector<FeedEvent> translate(const std::string& rawMessage) override;
private:
    // Any stateful protocol tracking goes here
};

} // namespace krn::feed
```

```cpp
// connectors/market/src/feed/CoinbaseAdapter.cpp
#include "krn/feed/CoinbaseAdapter.hpp"
#include <rapidjson/document.h>

namespace krn::feed {

std::vector<FeedEvent> CoinbaseAdapter::translate(const std::string& rawMessage) {
    rapidjson::Document doc;
    doc.Parse(rawMessage.c_str());
    if (doc.HasParseError() || !doc.IsObject()) return {};

    std::vector<FeedEvent> out;
    const std::string type = doc["type"].GetString();

    if (type == "match") {
        // Trade — emit OB trade + tick for TA
        std::string symbol = doc["product_id"].GetString();
        double price = std::stod(doc["price"].GetString());
        uint64_t size = static_cast<uint64_t>(std::stod(doc["size"].GetString()));

        out.push_back(ObTradeEvent{symbol, price, size, Aggressor::Unknown});

        // Build a tick so TA indicators fire
        auto payload = std::make_shared<rapidjson::Document>();
        payload->SetObject();
        auto& a = payload->GetAllocator();
        payload->AddMember("price", price, a);
        payload->AddMember("last_size", static_cast<double>(size), a);
        out.push_back(TickEvent{symbol, std::move(payload)});
    }
    // Handle "open", "done", "change" for OB events...

    return out;
}

} // namespace krn::feed
```

Wire it up **via the ingress factory + INI** (ENC-31) — *not* by editing
`main.cpp`. The `market.wsclient` factory in
`connectors/market/src/MarketConnector.cpp` constructs a `WsFeedClient` with the
adapter named by the `ingress.N.adapter` key, so adding a `coinbase` adapter
means teaching that factory the new adapter name and adding an INI entry:

```ini
ingress.0.kind    = market.wsclient
ingress.0.url     = wss://ws-feed.exchange.coinbase.com
ingress.0.adapter = coinbase
ingress.0.symbols = BTC-USD,ETH-USD
```

The composition root reads `cfg.ingress[]`, looks the `kind` up in
`IngressRegistry`, and drives the ingress source's lifecycle centrally. There is
no hand-wired `WsFeedClient` construction in `main.cpp`.

### Naming the feed from the environment (ENC-1940)

`krn_server` also reads two environment variables, for an ITCH feed only:

| Variable | Meaning |
|---|---|
| `KRN_FEED_URL` | a `ws://` or `wss://` feed URL; becomes a `market.wsclient` ingress with `adapter = itch` |
| `KRN_FEED_SYMBOLS` | comma-separated symbols to subscribe; unset or empty means `*` (all) |

The config file wins. The environment applies only when the file declares no
`ingress.N.*` entries and no legacy `feedUrl` / `feed.N.url`, and the boot log
then says `config.feed_from_env`. When `KRN_FEED_URL` is set but cannot apply,
the log says `config.env_ignored` with the reason, unless the file already
dials that same URL (as `tools/stack.sh`'s generated conf does). A value that
is not `ws://` / `wss://` is refused the same way, at error level. A forum pull
(`FORUM_URL`) still replaces the whole ingress list afterwards.

A server with no pulling ingress at all, only the `market.feedserver`
listener, logs `config.no_feed_source` at boot: it receives data only if
something pushes ticks to `feedPort`.

## Existing Adapters

### ItchAdapter

Translates NASDAQ ITCH JSON protocol messages. Handles:

- `stock_directory` — symbol registration + $0.01 tick size
- `add_order` / `add_order_mpid` — order book additions
- `order_executed` — partial/full fills (emits OB update/delete + trade + tick)
- `order_cancel` — partial cancellations
- `order_delete` — full removals
- `order_replace` — delete old + add new
- `trade` — direct trade reports
- `system_event` — logged, no events emitted

Maintains internal state for `stockLocate → symbol` mapping and live order tracking (needed to resolve partial fills into absolute sizes).

## TCP FeedServer

The TCP `FeedServer` (port 9001) accepts the GMA wire protocol directly and is **not** behind an adapter. It supports:

- Market ticks: `{"symbol":"AAPL","lastPrice":187.42,"volume":350}`
- OB commands: `{"type":"ob","action":"add","symbol":"AAPL","id":1,"side":"bid","price":187.40,"size":100}`
- Control: `{"type":"control","action":"reset","symbol":"AAPL"}`

`ob` lines (`ticksize`, `add`, `update`, `delete`, `trade`) are translated to
`FeedEvent`s by `feed::translateObJson` (`krn/feed/ObJsonTranslator.hpp`) and
applied through the same `IngressApplier` as `WsFeedClient`. Two optional
order-flow fields use the `FeedEvent` names (ENC-1645): `"cause"` (`"execution"`,
`"cancel"`, `"replace"`, `"unknown"`) on `update`/`delete`, and `"tsNs"` (uint64,
ns since the epoch) on `add`/`update`/`delete`/`trade`. Like `"priority"`, a
mistyped optional field is ignored rather than rejected. An `ob trade` is never
`bookNeutral`: it consumes the book, and flow observers see it as
`unattributed`.

This is GMA's own protocol — it's already source-agnostic. External vendor feeds go through `WsFeedClient` + an adapter.

## File Reference

| File | Purpose |
|------|---------|
| `connectors/market/include/krn/feed/IFeedAdapter.hpp` | Adapter interface |
| `connectors/market/include/krn/feed/FeedEvent.hpp` | Canonical event types |
| `connectors/market/include/krn/feed/ItchAdapter.hpp` | ITCH adapter header |
| `connectors/market/src/feed/ItchAdapter.cpp` | ITCH adapter implementation |
| `connectors/market/include/krn/market/MarketFieldMap.hpp` | Configurable field mapping (replaces `SourceProfile`) |
| `connectors/market/include/krn/market/WsFeedClient.hpp` | WebSocket transport (adapter-agnostic) |
| `connectors/market/src/ws/WsFeedClient.cpp` | Transport implementation |
| `connectors/market/include/krn/feed/IngressApplier.hpp` | Frame application: seq gate, routing, flow observers |
| `connectors/market/include/krn/feed/IFlowObserver.hpp` | `IFlowObserver`, `FlowObservation`, `FlowObserverRegistry` |
| `connectors/market/include/krn/feed/ObJsonTranslator.hpp` | FeedServer JSON `ob` line → `FeedEvent` |
| `tests/feed/IngressApplierTest.cpp` | IngressApplier / observer / FeedServer JSON tests |
| `tests/feed/ItchAdapterTest.cpp` | ITCH adapter unit tests |
| `tests/connectors/MarketFieldMapTest.cpp` | `MarketFieldMap` field-mapping tests |
| `tests/feed/FeedEventDispatchTest.cpp` | FeedEvent variant type tests |

## Testing

Tests live in `tests/feed/` and cover three areas:

### ItchAdapterTest

Exercises every ITCH message type through `ItchAdapter::translate()`:

- **stock_directory** — symbol registration, trailing-space trimming, $0.01 tick size emission
- **add_order / add_order_mpid** — ObAddEvent production, side parsing (B/S), missing field rejection
- **order_executed** — full fill (delete + trade + tick), partial fill (update + trade + tick), unknown order handling
- **order_cancel** — partial cancel (size reduction), full cancel (delete)
- **order_delete** — removal, double-delete produces nothing
- **order_replace** — delete old + add new, preserves side, unknown orig produces nothing
- **trade** — ObTradeEvent + TickEvent, aggressor parsing, string price format ("185.2500")
- **system_event** — emits no events; a dated one (ENC-1826) anchors the session date (ItchAtomicsTest 7–7f)
- **Invalid input** — malformed JSON, missing type field, unknown type
- **Order-flow fields** — `cause`, `tsNs` = 0 (unknown: no session date yet, and no clock read; dated tsNs in ItchAtomicsTest, ENC-1827), `itch.sessionTz` validation, `matchNumber`, `restingOrderId`, `replacesOrderId` for every ITCH row; M4 eviction emits nothing; `order_executed_with_price` stays unrouted
- **Full lifecycle** — stateful test: directory → add → partial fill → partial cancel → replace → full fill → verify cleanup

### MarketFieldMapTest (`tests/connectors/MarketFieldMapTest.cpp`)

Verifies that the `MarketTickComputer` respects `MarketFieldMap` field mappings:

- **Default profile** — `lastPrice` triggers TA, `price` fallback works
- **Custom profile** — non-standard field names (e.g., `last_trade_price`, `last_trade_volume`) trigger TA correctly
- **Unmapped fields** — tick with `lastPrice` is ignored when profile only maps `trade_px`
- **Priority order** — first matching field in the list wins when tick contains multiple candidates
- **Raw listeners** — listeners on raw field names still fire regardless of profile config
- **No match** — no matching price field skips TA entirely
- **Dynamic skip list** — config-driven TA periods (e.g., `sma_7`, `sma_14`) are computed and stored
- **History accumulation** — multiple ticks build correct SMA with custom fields

### FeedEventDispatchTest (13 tests)

Validates the `FeedEvent` variant types:

- Construction and field access for all 7 event types
- Default values (priority=0, aggressor=Unknown, epoch=0)
- Optional fields on `ObUpdateEvent` (price-only, size-only, both)
- `std::visit` covers all variant alternatives
- Move semantics (payload transferred, not copied)
- Variant index stability (for future binary serialization)

### Running the tests

```bash
# All tests
cd build && ctest --output-on-failure

# Just feed adapter tests
./krn_market_tests --gtest_filter="ItchAdapter*:MarketFieldMap*:FeedEvent*"

# Just one suite
./krn_market_tests --gtest_filter="ItchAdapterTest.*"
```

### Writing tests for a new adapter

Follow the same pattern as `ItchAdapterTest.cpp`:

1. Construct your adapter: `YourAdapter adapter;`
2. Build raw JSON strings matching your source's wire format
3. Call `adapter.translate(msg)` and assert on the returned `vector<FeedEvent>`
4. Use the `hasEvent<T>`, `getEvent<T>`, `countEvents<T>` helpers from the test file
5. Test stateful sequences (order lifecycle) with multiple `translate()` calls on the same adapter instance
6. Test invalid/malformed input produces empty results
