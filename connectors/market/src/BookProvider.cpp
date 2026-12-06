#include "krn/market/BookProvider.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <utility>

#include "krn/book/DepthTypes.hpp"

namespace krn::market {

namespace {

// One ladder view of the book as an `ob::Snapshot` (ENC-1741: `.agg` keys
// read the aggregated (L2) ladder, the default (`.per`) the per-order (L3)
// one; each level carries its order count, NaN when the venue's L2 summary
// gave none).
ob::Snapshot toSnapshot(const DepthView& ds, double tick) {
  ob::Snapshot snap;
  auto toLevel = [tick](const LevelView& l) -> ob::Level {
    const double dpx = static_cast<double>(l.price.ticks) * tick;
    const double dsz = static_cast<double>(l.size);
    const double orders = l.orders > 0 ? static_cast<double>(l.orders)
                                       : std::numeric_limits<double>::quiet_NaN();
    return {dpx, dsz, orders, dpx * dsz};
  };
  for (const auto& l : ds.bids) snap.bids.levels.push_back(toLevel(l));
  for (const auto& l : ds.asks) snap.asks.levels.push_back(toLevel(l));
  snap.meta.seq = ds.seq;
  snap.meta.epoch = ds.epoch;
  snap.meta.bidLevels = snap.bids.levels.size();
  snap.meta.askLevels = snap.asks.levels.size();
  // last_change_ms: the exchange event time of the last change applied to
  // this book, in ms since the Unix epoch. Data-driven, never the wall
  // clock (chart fill SPEC D-f, ENC-1767); 0 until a timed change arrives.
  snap.meta.lastChangeMs = static_cast<int64_t>(ds.lastChangeTsNs / 1'000'000ULL);
  // is_stale: no staleness/heartbeat signal is exposed by DepthSnapshot or
  // any OrderBookManager public query within this lane's allowlist, so it
  // stays false. Deriving real staleness needs feed-liveness state from the
  // order-book layer (out of allowlist) — see ENC-786 L9.
  snap.meta.stale = false;
  return snap;
}

LadderView ladderOf(ob::Mode mode) {
  return (mode == ob::Mode::Agg) ? LadderView::Aggregated : LadderView::PerOrder;
}

} // namespace

BookProvider makeBookProvider(std::shared_ptr<OrderBookManager> books) {
  BookProvider bp;
  bp.books = std::move(books);
  auto obManager = bp.books;
  bp.source = std::make_shared<ob::FunctionalSnapshotSource>(
    [obManager](const std::string& symbol,
                std::size_t maxLevels,
                ob::Mode mode,
                std::optional<std::pair<double, double>> /*priceBand*/) -> ob::Snapshot {
      return toSnapshot(obManager->buildDepthView(symbol, maxLevels, ladderOf(mode)),
                        obManager->getTickSize(symbol));
    },
    [obManager](const std::string& symbol) -> double {
      return obManager->getTickSize(symbol);
    });
  bp.provider = std::make_shared<ob::Provider>(bp.source, 10, 10);
  return bp;
}

double BookProvider::get(const std::string& symbol, const std::string& fullKey) const {
  if (!books || !provider || !books->bookReadable(symbol))
    return std::numeric_limits<double>::quiet_NaN();
  return provider->get(symbol, fullKey);
}

double BookProvider::getAsOf(const std::string& symbol, const std::string& fullKey,
                             std::int64_t asOfEventTimeNs) const {
  if (!books || !provider) return std::numeric_limits<double>::quiet_NaN();
  // Throws below the history kept (and with no history kept at all), before
  // anything else is judged: the read is then empty, never a newer book.
  if (books->asOfRetentionNs() <= 0 || asOfEventTimeNs < books->asOfFloorNs(symbol))
    (void)books->buildDepthViewAsOf(symbol, 0, LadderView::PerOrder, asOfEventTimeNs);
  if (!books->bookReadableAsOf(symbol, asOfEventTimeNs))
    return std::numeric_limits<double>::quiet_NaN();
  const double tick = books->getTickSize(symbol);
  return provider->evalWith(fullKey, [&](std::size_t depth, ob::Mode mode) {
    return toSnapshot(books->buildDepthViewAsOf(symbol, depth, ladderOf(mode), asOfEventTimeNs),
                      tick);
  });
}

PinnedBookRead::PinnedBookRead(std::shared_ptr<const OrderBookManager> books,
                               std::string symbol, std::size_t depth)
  : books_(std::move(books)),
    symbol_(std::move(symbol)),
    // At least the evaluator's per-level default (10), which every key asks
    // for: so one ladder serves them all.
    depth_(std::max<std::size_t>(depth, 10)),
    mark_(books_ ? books_->asOfKnownMark(symbol_) : 0),
    // The first Clear anchors the book once and for all, so readable here
    // plus readable as of T (the anchor's time, which never moves) is the
    // answer at the pin, whenever it is read.
    readable_(books_ && books_->bookReadable(symbol_)) {}

double PinnedBookRead::get(const std::string& fullKey, std::int64_t asOfEventTimeNs) {
  if (!books_) return std::numeric_limits<double>::quiet_NaN();
  // The same evaluator BookProvider registers (its per-level default, 10).
  static const ob::Provider evaluator(nullptr, 10, 10);
  // Every key is answered from `depth_` levels (the class comment): a key's
  // own depth hint (256 for ob.meta.*) never forces a second build.
  auto capture = [&](std::size_t /*depth*/, ob::Mode mode) -> ob::Snapshot {
    const std::size_t want = depth_;
    if (cache_.mode != static_cast<int>(mode) || cache_.asOfNs != asOfEventTimeNs ||
        cache_.depth < want) {
      // Throws below the history kept, with none kept, or past the mark's.
      cache_.snap = toSnapshot(books_->buildDepthViewAsOf(symbol_, want, ladderOf(mode),
                                                          asOfEventTimeNs, mark_),
                               books_->getTickSize(symbol_));
      cache_.mode = static_cast<int>(mode);
      cache_.asOfNs = asOfEventTimeNs;
      cache_.depth = want;
    }
    return cache_.snap;
  };
  // Judged in getAsOf's order: an unanswerable time throws before a book
  // not readable then reads NaN.
  (void)capture(depth_, ob::Mode::Per);
  if (!readable_ || !books_->bookReadableAsOf(symbol_, asOfEventTimeNs))
    return std::numeric_limits<double>::quiet_NaN();
  return evaluator.evalWith(fullKey, capture);
}

} // namespace krn::market
