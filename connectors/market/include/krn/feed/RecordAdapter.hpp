#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

#include "krn/book/OrderBook.hpp"        // Aggressor
#include "krn/engine/SymbolTable.hpp"    // krn::data::SymbolTable (krn engine)
#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IngressApplier.hpp"

namespace krn::feed {

// ENC-1768 (chart fill SPEC specs/2026-12-01-chart-fill/SPEC.md D-i, §2.4
// item 4): stored L1 records -> the market plugin's FeedEvents -> the one
// socket-free entry, IngressApplier::apply. History is just more data (D-g),
// so a replayed record goes through exactly the code a live frame does.
//
// THE RECORD SHAPES ARE MIRRORS, NOT INCLUDES. The records themselves are
// krn-data's `krn::data::BookRecord` (one `book_events` row) and
// `krn::data::TickRecord` (one `trades` row). The repo edge runs krn-data ->
// krn-common, never the reverse (krn-data CLAUDE.md), so this file cannot name
// them. `MboRecord` and `TradeRecord` carry the fields the adapter reads,
// under the same names, units and enumerator values; krn-data's ReplaySource
// (ENC-1773) copies them across field by field. Prices are int64 at krn-data's
// fixed 1e-9 scale (`kRecordPriceScale`), with INT64_MIN as "no price".
//
// ONE VENUE MESSAGE = ONE FRAME. `book_events` rows that share (symbol,
// ts_event, provider_seq) came from one venue message, as one ITCH message is
// one live frame. `onMbo` buffers a message's rows and applies them as one
// frame when the next message starts (or on `flush`). The store does not order
// the rows of one message, so the frame imposes the live ItchAdapter's order:
// book mutations first (Clear, TickSize, Delete, Update, Add; ties keep record
// order, so a replace deletes before it adds), then each execution's print,
// then its trade tick.
//
// MBO-DERIVED TRADES ARE BOOK-NEUTRAL (D-i). On MBO the book effect of an
// execution arrives as its own Update/Delete row, so the derived ObTradeEvent
// is always `bookNeutral`: applying it with consumption would take the fill
// off the book a second time.
//
// ONE EXECUTION = ONE TRADE. DBN reports an execution as two `Trade` rows of
// one message: `T` (the aggressor; order_id 0) and `F` (the resting fill;
// order_id = the resting order). Measured on the L1 sample (XNAS.ITCH MSFT
// 2022-06-10, 1000 rows): 91 messages carry one T and one F at the same price
// and size, 66 carry a lone T (a hidden print), none carry a lone F; the T/F
// order within a message varies. The live ItchAdapter emits ONE trade per
// execution, so here each F is paired with an unpaired T at its price and
// size, and the pair is one trade: aggressor from the T (else the F), resting
// order from the F. An unpaired T is one trade on its own, and so is an
// unpaired F in a message that carries a T.
//
// AN F-ONLY MESSAGE IS NOT A PRINT (ENC-2022). At an opening or closing cross,
// Databento MBO carries each displayed order filled in the cross as its own
// message, an F plus the Delete/Update that takes it off, with NO T; the cross
// print is a separate message, one lone T (order id 0, no side). So an F in a
// message with no T is a book-only fill: its removal row still applies (cause
// Execution), but it derives no ObTradeEvent and no trade tick, or the cross's
// displayed shares would be counted twice. Measured on NVDA (ENC-1777): 19
// such messages over 2026-10-27/29 and 11-05, the only derived trades the
// `trades` table did not have. Counted in Stats::bookOnlyFills. A mutation of
// the order an F names, in the same message, is cause Execution; every other
// mutation is cause Unknown (a book_events row does not say why). Known
// limits: if a venue's Cancel for a fill ever lands under a different
// (ts_event, provider_seq) from its T/F, that removal is cause Unknown (the
// book is still right); and an execution of an order the replay never saw
// added still yields its trade tick, where live ItchAdapter drops it.
//
// REFUSED, COUNTED, NEVER GUESSED: an Add with no side (`RecordSide::None`) or
// no price; a TickSize with no price; a record whose symbol id the table does
// not know. No `seq` is set on any event: provider_seq is a channel sequence,
// not a per-symbol one, and OrderBookManager::onSeq would read every gap in
// it as a book gap.
//
// A CLEAR EMPTIES THE BOOK (ENC-1757, SPEC D-u). A Clear row becomes
// ObResetEvent{epoch, emptyBook = true, tsNs = its ts_event}: the book is
// emptied, takes the new epoch and keeps applying. Replay sends no snapshot,
// ever. This is what the data says: a vendor day file's plain Clear starts an
// empty book, and every vendor opening block (Clear + resting Adds, flagged
// F_SNAPSHOT, which ingest moves to `book_snapshots`) equals the book carried
// over from the day before (measured on NVDA, 2026-10-16..27: 0 orders
// missing, 0 extra, 0 different). So book_events alone rebuild the book
// exactly from its last Clear on.
//
// THE CLEAR ANCHOR. The first book_events row an adapter takes switches its
// OrderBookManager to `setRequireClearAnchor(true)`: a symbol's book is not
// readable (the `ob` provider answers NaN, no data) until the replay has
// applied a Clear for it, because a replay that starts mid-week holds only the
// orders added since it started. The market plugin declares how far back its
// warm-up must reach to find one (MarketConfig `book.warmupHours`).
//
// Known limit: a Clear keeps the tick size (instrument state), so a TickSize
// row sent once, before the replay's start, would be missed and the book would
// keep the default tick. krn-data's Databento path writes no TickSize rows
// today, so every replay is on the same tick.
//
// NEVER BOTH TABLES (D-i, data-layer C13). One adapter takes either
// `book_events` rows or `trades` rows; the second kind throws
// std::logic_error. The same execution is in both tables.
//
// EVENT TIME. Every event carries the record's ts_event: `tsNs` /
// `timestampNs` on the book and trade events, and `timestampNs` on the trade
// tick, which IngressApplier passes to the engine as `Event::eventTimeNs`
// (D-f). No clock is read.
//
// Not thread-safe; one adapter per replay, on the replay's strand.

inline constexpr std::int64_t kRecordPriceScale = 1'000'000'000LL;  // 1e-9
inline constexpr std::int64_t kRecordNoPrice    = std::numeric_limits<std::int64_t>::min();

/// Mirrors krn::data::Side. `None`: the venue gave no side.
enum class RecordSide : std::uint8_t { Bid = 0, Ask = 1, None = 2 };

/// Mirrors krn::data::BookAction (itself a mirror of the FeedEvent variants).
enum class RecordBookAction : std::uint8_t {
    Add = 0, Update = 1, Delete = 2, Trade = 3, TickSize = 4, Clear = 5,
};

/// One `book_events` row (krn::data::BookRecord), as the adapter reads it.
struct MboRecord {
    std::int64_t     tsEventNs   = 0;
    std::uint64_t    providerSeq = 0;
    std::uint32_t    symbolId    = 0;   // krn::data::SymbolId; 0 = none
    RecordBookAction action      = RecordBookAction::Add;
    RecordSide       side        = RecordSide::None;     // the RESTING side
    Aggressor        aggressor   = Aggressor::Unknown;   // Trade rows only
    std::int64_t     price       = kRecordNoPrice;
    std::uint64_t    size        = 0;   // Update: the new remaining size
    std::uint64_t    orderId     = 0;   // 0 = the venue supplied none
    std::uint64_t    priority    = 0;
    std::uint32_t    epoch       = 0;   // Clear: the new epoch
};

/// One `trades` row (krn::data::TickRecord, kind Trade), as the adapter reads it.
struct TradeRecord {
    std::int64_t  tsEventNs   = 0;
    std::uint64_t providerSeq = 0;
    std::uint32_t symbolId    = 0;
    std::int64_t  price       = kRecordNoPrice;
    std::uint64_t size        = 0;
    Aggressor     aggressor   = Aggressor::Unknown;
};

class RecordAdapter {
public:
    struct Stats {
        std::uint64_t mboRecords     = 0;   // book_events rows taken
        std::uint64_t tradeRecords   = 0;   // trades rows taken
        std::uint64_t frames         = 0;   // frames applied
        std::uint64_t trades         = 0;   // derived trades (one per execution)
        std::uint64_t pairedFills    = 0;   // F rows folded into a T
        std::uint64_t bookOnlyFills  = 0;   // F rows of a message with no T: not prints
        std::uint64_t refusedNoSide  = 0;   // Add with RecordSide::None
        std::uint64_t refusedNoPrice = 0;   // Add / TickSize / trade with no price
        std::uint64_t unknownSymbol  = 0;   // records whose symbol id is not in the table
    };

    /// `symbols` resolves a record's symbolId to the ticker the book and the
    /// engine key on; it must outlive the adapter (krn-data's replay table).
    RecordAdapter(IngressApplier& applier, const krn::data::SymbolTable& symbols);

    /// One `book_events` row, in (ts_event, provider_seq) order. Applies the
    /// previously buffered message when this row starts a new one.
    void onMbo(const MboRecord& r);

    /// One `trades` row: one frame, applied now.
    void onTrade(const TradeRecord& r);

    /// Apply the buffered message, if any. Call at the end of a replay.
    void flush();

    const Stats& stats() const noexcept { return stats_; }

    /// The frame for one venue message: `rows` share (symbol, ts_event,
    /// provider_seq). Pure; no adapter state.
    static std::vector<FeedEvent> translateMessage(const std::vector<MboRecord>& rows,
                                                   const std::string& symbol,
                                                   Stats* stats = nullptr);

    /// The frame for one `trades` row. Pure.
    static std::vector<FeedEvent> translateTrade(const TradeRecord& r,
                                                 const std::string& symbol,
                                                 Stats* stats = nullptr);

    /// int64 at 1e-9 -> the double the live path parses (exact for any price
    /// the wire writes as a decimal with at most 9 places).
    static double toDouble(std::int64_t fixed) noexcept {
        return static_cast<double>(fixed) / static_cast<double>(kRecordPriceScale);
    }

private:
    enum class Kind : std::uint8_t { None, Mbo, Trades };
    void claim(Kind k);
    bool resolve(std::uint32_t symbolId, std::string& out);

    IngressApplier&                 applier_;
    const krn::data::SymbolTable&   symbols_;
    Kind                            kind_ = Kind::None;
    std::vector<MboRecord>          pending_;
    std::string                     pendingSymbol_;
    Stats                           stats_;
};

} // namespace krn::feed
