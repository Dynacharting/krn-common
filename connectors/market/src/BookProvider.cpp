#include "krn/market/BookProvider.hpp"

#include <cstdint>
#include <limits>
#include <optional>
#include <utility>

#include "krn/book/DepthTypes.hpp"

namespace krn::market {

BookProvider makeBookProvider(std::shared_ptr<OrderBookManager> books) {
  BookProvider bp;
  bp.books = std::move(books);
  auto obManager = bp.books;
  bp.source = std::make_shared<ob::FunctionalSnapshotSource>(
    [obManager](const std::string& symbol,
                std::size_t maxLevels,
                ob::Mode mode,
                std::optional<std::pair<double, double>> /*priceBand*/) -> ob::Snapshot {
      // ENC-1741: `.agg` keys read the aggregated (L2) ladder, the default
      // (`.per`) the per-order (L3) one; each level carries its order count
      // (NaN when the venue's L2 summary gave none).
      ob::Snapshot snap;
      const LadderView view = (mode == ob::Mode::Agg) ? LadderView::Aggregated
                                                      : LadderView::PerOrder;
      auto ds = obManager->buildDepthView(symbol, maxLevels, view);
      double tick = obManager->getTickSize(symbol);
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

} // namespace krn::market
