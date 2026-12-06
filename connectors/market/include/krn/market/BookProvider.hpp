#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "krn/book/OrderBookManager.hpp"
#include "krn/ob/FunctionalSnapshotSource.hpp"
#include "krn/ob/ObProvider.hpp"

namespace krn::market {

// The market plugin's `ob.*` reader over one OrderBookManager: what
// MarketConnector registers under the `ob` namespace, built in one place so a
// test reads the book exactly as the engine does.
struct BookProvider {
  std::shared_ptr<OrderBookManager>             books;
  std::shared_ptr<ob::FunctionalSnapshotSource> source;
  std::shared_ptr<ob::Provider>                 provider;

  // One `ob.*` key of `symbol`. NaN (no data) for an unknown key, and
  // (ENC-1757) for a book that is not readable yet: a book_events replay that
  // has not reached its first Clear for the symbol
  // (OrderBookManager::bookReadable).
  double get(const std::string& symbol, const std::string& fullKey) const;

  // ENC-1894 (chart-fill SPEC M6, D-u): `get` as of event time T, the
  // `AsOfProviderFn` the plugin registers for `ob`. Answers from the book
  // built from changes at event times <= T only
  // (OrderBookManager::buildDepthViewAsOf); NaN when the book was not
  // readable as of T (a replay before its first Clear). Throws when T is
  // older than the history kept, or no history is kept: the read is then
  // empty, never a newer book.
  double getAsOf(const std::string& symbol, const std::string& fullKey,
                 std::int64_t asOfEventTimeNs) const;
};

BookProvider makeBookProvider(std::shared_ptr<OrderBookManager> books);

// ENC-1909 (chart-fill D-g, M6): one symbol's book PINNED as known when this
// is built (OrderBookManager::asOfKnownMark), read later as of any event time
// with every change that arrived after the pin taken back out. So a read made
// on another thread, any time later, answers what a read at the pin would
// have: the answer depends on the input order, never on when it runs.
//
// `get` answers one `ob.*` key exactly as BookProvider::getAsOf would have at
// the pin: NaN for an unknown key and for a book not readable as of T as
// known then; throws below the history kept, with no history kept, and when
// the changes after the pin are no longer kept. The ladder behind a time is
// built once, at max(`depth`, 10) levels, and EVERY key is answered from it
// (one ladder read per sample): a key that would look deeper — a level past
// it, a price band, `ob.meta.levels.*` — sees only those levels. BookDepth
// reads `ob.meta.seq` and levels 1..depth, which it answers exactly.
//
// Not thread-safe: one reader, one thread at a time.
class PinnedBookRead {
public:
  PinnedBookRead(std::shared_ptr<const OrderBookManager> books, std::string symbol,
                 std::size_t depth);

  double get(const std::string& fullKey, std::int64_t asOfEventTimeNs);

  std::uint64_t mark() const noexcept { return mark_; }

private:
  std::shared_ptr<const OrderBookManager> books_;
  std::string   symbol_;
  std::size_t   depth_;
  std::uint64_t mark_;
  bool          readable_;   // the book was readable at the pin (its anchor known)
  struct Cached {
    std::int64_t asOfNs = 0;
    int          mode = -1;
    std::size_t  depth = 0;
    ob::Snapshot snap;
  };
  Cached cache_;
};

} // namespace krn::market
