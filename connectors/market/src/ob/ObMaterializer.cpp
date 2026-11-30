#include "krn/ob/ObMaterializer.hpp"

#include <algorithm>
#include <limits>
#include <cmath>

namespace krn::ob {

static inline const Ladder& bySide(const Snapshot& s, Side side) {
  return (side == Side::Bid) ? s.bids : s.asks;
}

// ------------------------------------------------------------
// Basic helpers
// ------------------------------------------------------------

double bestPrice(const Snapshot& s, Side side) {
  const auto& L = bySide(s, side);
  if (L.levels.empty())
    return std::numeric_limits<double>::quiet_NaN();
  return L.levels.front().price;
}

double bestSize(const Snapshot& s, Side side) {
  const auto& L = bySide(s, side);
  if (L.levels.empty())
    return 0.0;
  return L.levels.front().size;
}

double spread(const Snapshot& s) {
  if (s.bids.levels.empty() || s.asks.levels.empty())
    return std::numeric_limits<double>::quiet_NaN();
  return s.asks.levels.front().price - s.bids.levels.front().price;
}

double mid(const Snapshot& s) {
  if (s.bids.levels.empty() || s.asks.levels.empty())
    return std::numeric_limits<double>::quiet_NaN();
  return 0.5 * (s.asks.levels.front().price + s.bids.levels.front().price);
}

// ------------------------------------------------------------
// Level-based metrics
// ------------------------------------------------------------

double levelIdx(const Snapshot& s, const LevelIdx& spec) {
  const auto& L = bySide(s, spec.side);
  if (spec.n <= 0 || static_cast<size_t>(spec.n) > L.levels.size())
    return std::numeric_limits<double>::quiet_NaN();

  const auto& lvl = L.levels[spec.n - 1];

  switch (spec.attr) {
    case Target::Price:    return lvl.price;
    case Target::Size:     return lvl.size;
    case Target::Orders:   return lvl.orders;
    case Target::Notional: return lvl.notional;
    default:               return std::numeric_limits<double>::quiet_NaN();
  }
}

double levelPx(const Snapshot& s, const LevelPx& spec, double /*tick*/) {
  const auto& L = bySide(s, spec.side);
  for (const auto& lvl : L.levels) {
    if (lvl.price == spec.px) {
      switch (spec.attr) {
        case Target::Price:    return lvl.price;
        case Target::Size:     return lvl.size;
        case Target::Orders:   return lvl.orders;
        case Target::Notional: return lvl.notional;
        default:               return std::numeric_limits<double>::quiet_NaN();
      }
    }
  }
  return std::numeric_limits<double>::quiet_NaN();
}

// ------------------------------------------------------------
// Range reductions (ENC-1741)
// ------------------------------------------------------------
//
// One reducer for both range families. Over the selected levels:
//   count — how many levels are populated (reads no target);
//   sum   — Σ target (0 over no levels);
//   avg / min / max — of the target (NaN over no levels).
// A NaN target value (an unknown order count or notional) makes sum, avg,
// min and max NaN: an unknown term makes the whole reduction unknown.

namespace {

double targetOf(const Level& lvl, Target t) {
  switch (t) {
    case Target::Price:    return lvl.price;
    case Target::Size:     return lvl.size;
    case Target::Orders:   return lvl.orders;
    case Target::Notional: return lvl.notional;
    default:               return std::numeric_limits<double>::quiet_NaN();
  }
}

class RangeReducer {
public:
  RangeReducer(Reduce r, Target t) : reduce_(r), target_(t) {}

  void add(const Level& lvl) {
    ++n_;
    if (reduce_ == Reduce::Count) return;
    const double v = targetOf(lvl, target_);
    sum_ += v;   // NaN propagates
    if (std::isnan(v)) { nan_ = true; return; }
    mn_ = std::min(mn_, v);
    mx_ = std::max(mx_, v);
  }

  double result() const {
    constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
    switch (reduce_) {
      case Reduce::Count: return static_cast<double>(n_);
      case Reduce::Sum:   return sum_;
      case Reduce::Avg:   return n_ > 0 ? sum_ / n_ : kNaN;
      case Reduce::Min:   return (n_ > 0 && !nan_) ? mn_ : kNaN;
      case Reduce::Max:   return (n_ > 0 && !nan_) ? mx_ : kNaN;
      default:            return kNaN;
    }
  }

private:
  Reduce reduce_;
  Target target_;
  int    n_   = 0;
  double sum_ = 0.0;
  double mn_  = std::numeric_limits<double>::infinity();
  double mx_  = -std::numeric_limits<double>::infinity();
  bool   nan_ = false;
};

} // namespace

// By level index: levels lv.a..lv.b (1-based, inclusive), clamped to the
// levels present.
double rangeIdxReduce(const Snapshot& s, const RangeIdxSpec& spec) {
  const auto& L = bySide(s, spec.side);
  RangeReducer r(spec.reduce, spec.target);

  const int lo = std::max(1, spec.lv.a);
  const int hi = std::min(static_cast<int>(L.levels.size()), spec.lv.b);
  for (int i = lo - 1; i < hi; ++i)
    r.add(L.levels[i]);

  return r.result();
}

// By price band: levels priced in [p1, p2].
double rangePxReduce(const Snapshot& s, const RangePxSpec& spec, double /*tick*/) {
  const auto& L = bySide(s, spec.side);
  RangeReducer r(spec.reduce, spec.target);

  for (const auto& lvl : L.levels) {
    if (lvl.price < spec.p1 || lvl.price > spec.p2)
      continue;
    r.add(lvl);
  }

  return r.result();
}

// ------------------------------------------------------------
// Imbalance
// ------------------------------------------------------------

double imbalanceLevels(const Snapshot& s, Range r) {
  double bidQty = 0.0;
  double askQty = 0.0;

  const int lo = std::max(1, r.a);
  // Clamp the upper bound to the deepest populated side so a degenerate range
  // (e.g. ob.imbalance.levels.1-2000000000) can't spin billions of empty
  // iterations — mirrors the clamping in rangeIdxReduce / vwapLevels.
  const int maxDepth = static_cast<int>(
      std::max(s.bids.levels.size(), s.asks.levels.size()));
  const int hi = std::min(r.b, maxDepth);

  for (int i = lo - 1; i < hi; ++i) {
    if (i < static_cast<int>(s.bids.levels.size()))
      bidQty += s.bids.levels[i].size;
    if (i < static_cast<int>(s.asks.levels.size()))
      askQty += s.asks.levels[i].size;
  }

  const double sum = bidQty + askQty;
  if (sum <= 0.0)
    return 0.0;

  return (bidQty - askQty) / sum;
}

double imbalanceBand(const Snapshot& s, double p1, double p2, double /*tick*/) {
  double bidQty = 0.0;
  double askQty = 0.0;

  for (const auto& l : s.bids.levels)
    if (l.price >= p1 && l.price <= p2)
      bidQty += l.size;

  for (const auto& l : s.asks.levels)
    if (l.price >= p1 && l.price <= p2)
      askQty += l.size;

  const double sum = bidQty + askQty;
  if (sum <= 0.0)
    return 0.0;

  return (bidQty - askQty) / sum;
}

// ------------------------------------------------------------
// Cumulative levels
// ------------------------------------------------------------

double cumLevels(const Snapshot& s, Side side, int N, Target target) {
  const auto& L = bySide(s, side);
  if (L.levels.empty() || N <= 0)
    return 0.0;

  const int count = std::min(N, static_cast<int>(L.levels.size()));
  double acc = 0.0;

  for (int i = 0; i < count; ++i) {
    const auto& lvl = L.levels[i];
    switch (target) {
      case Target::Price:    acc += lvl.price; break;
      case Target::Size:     acc += lvl.size; break;
      case Target::Orders:   acc += lvl.orders; break;
      case Target::Notional: acc += lvl.notional; break;
      default: break;
    }
  }
  return acc;
}

// ------------------------------------------------------------
// VWAP (by level range)
// ------------------------------------------------------------

double vwapLevels(const Snapshot& s, Side side, Range r) {
  const auto& L = bySide(s, side);
  if (L.levels.empty())
    return std::numeric_limits<double>::quiet_NaN();

  const int lo = std::max(1, r.a);
  const int hi = std::min(static_cast<int>(L.levels.size()), r.b);
  if (lo > hi)
    return std::numeric_limits<double>::quiet_NaN();

  double sumPV = 0.0;
  double sumV  = 0.0;

  for (int i = lo - 1; i < hi; ++i) {
    const auto& lvl = L.levels[i];
    sumPV += lvl.price * lvl.size;
    sumV  += lvl.size;
  }

  if (sumV <= 0.0)
    return std::numeric_limits<double>::quiet_NaN();

  return sumPV / sumV;
}

// ------------------------------------------------------------
// VWAP (by price band)
// ------------------------------------------------------------

double vwapPriceBand(const Snapshot& s, Side side, double p1, double p2, double /*tick*/) {
  const auto& L = bySide(s, side);

  double sumPV = 0.0;
  double sumV  = 0.0;

  for (const auto& lvl : L.levels) {
    if (lvl.price < p1 || lvl.price > p2)
      continue;
    sumPV += lvl.price * lvl.size;
    sumV  += lvl.size;
  }

  if (sumV <= 0.0)
    return std::numeric_limits<double>::quiet_NaN();

  return sumPV / sumV;
}

// ------------------------------------------------------------
// Meta
// ------------------------------------------------------------

double meta(const Snapshot& s, const std::string& field) {
  if (field == "seq")            return static_cast<double>(s.meta.seq);
  if (field == "epoch")          return static_cast<double>(s.meta.epoch);
  if (field == "is_stale")       return s.meta.stale ? 1.0 : 0.0;
  if (field == "levels.bid")     return static_cast<double>(s.meta.bidLevels);
  if (field == "levels.ask")     return static_cast<double>(s.meta.askLevels);
  if (field == "last_change_ms") return static_cast<double>(s.meta.lastChangeMs);
  return std::numeric_limits<double>::quiet_NaN();
}

// ------------------------------------------------------------
// Dispatcher
// ------------------------------------------------------------

double eval(const Snapshot& s, const ObKey& k) {
  switch (k.metric) {
    case Metric::Best:
      if (k.bestAttr == Target::Size)
        return bestSize(s, k.bestSide);
      return bestPrice(s, k.bestSide);

    case Metric::LevelIdx:
      return levelIdx(s, k.levelIdx);

    case Metric::LevelPx:
      return levelPx(s, k.levelPx, 0.0);

    case Metric::RangeIdx:
      return rangeIdxReduce(s, k.rangeIdx);

    case Metric::RangePx:
      return rangePxReduce(s, k.rangePx, 0.0);

    case Metric::Cum:
      return cumLevels(s, k.cumSide, k.cumN, k.cumTarget);

    case Metric::VWAP:
      return k.vwapByLevels
             ? vwapLevels(s, k.vwapSide, k.vwapLv)
             : vwapPriceBand(s, k.vwapSide, k.vwapP1, k.vwapP2, 0.0);

    case Metric::Imbalance:
      return k.imbByLevels
             ? imbalanceLevels(s, k.imbLv)
             : imbalanceBand(s, k.imbP1, k.imbP2, 0.0);

    case Metric::Spread:
      return spread(s);

    case Metric::Mid:
      return mid(s);

    case Metric::Meta:
      return meta(s, k.metaField);

    default:
      return std::numeric_limits<double>::quiet_NaN();
  }
}

} // namespace krn::ob
