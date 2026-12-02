#include "krn/market/BookDepth.hpp"

#include <cmath>
#include <map>
#include <stdexcept>
#include <utility>
#include <vector>

#include <rapidjson/document.h>

#include "krn/KeyFlow.hpp"
#include "krn/OutputKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/util/Logger.hpp"

namespace krn::market {

namespace {

// A level's price is on the grid when it is within this fraction of a tick of
// n * tick: the book stores whole ticks of ITS tick and converts with one
// multiply, so a price on the declared grid is off it by rounding only.
constexpr double kGridTolerance = 1e-6;

bool sameTick(double a, double b) {
  return std::fabs(a - b) <= kGridTolerance * std::fabs(b);
}

// The spec's tick: a finite number > 0. Throws naming the node.
double tickOf(const rapidjson::Value& v) {
  auto t = v.FindMember("tick");
  if (t == v.MemberEnd() || !t->value.IsNumber())
    throw std::runtime_error("BookDepth: 'tick' (the price grid, in the symbol's "
                             "units, e.g. 0.01) is required");
  const double tick = t->value.GetDouble();
  if (!std::isfinite(tick) || tick <= 0.0)
    throw std::runtime_error("BookDepth: 'tick' must be a finite number > 0");
  return tick;
}

int levelsOf(const rapidjson::Value& v) {
  auto l = v.FindMember("levels");
  if (l == v.MemberEnd()) return BookDepth::kDefaultLevels;
  if (!l->value.IsInt() || l->value.GetInt() < 1 ||
      l->value.GetInt() > BookDepth::kMaxLevels)
    throw std::runtime_error("BookDepth: 'levels' must be an integer in 1.." +
                             std::to_string(BookDepth::kMaxLevels));
  return l->value.GetInt();
}

std::string streamKeyOf(const rapidjson::Value& v, const std::string& dflt) {
  auto s = v.FindMember("streamKey");
  return (s != v.MemberEnd() && s->value.IsString()) ? std::string(s->value.GetString())
                                                     : dflt;
}

OutputKey priceKey(double tick) {
  OutputKey k;
  k.name  = "price";
  k.dtype = OutputKey::Dtype::Float64;
  k.kind  = OutputKey::Kind::Ordered;
  k.grid  = OutputKeyScalar::ofFloat64(tick);
  return k;
}

std::optional<double> registryRead(const std::string& symbol, const std::string& key,
                                   std::int64_t asOfNs) {
  return asOfNs > 0 ? AtomicProviderRegistry::tryResolveAsOf(symbol, key, asOfNs)
                    : AtomicProviderRegistry::tryResolve(symbol, key);
}

} // namespace

BookDepth::BookDepth(std::string symbol, double tick, int levels,
                     std::shared_ptr<const OrderBookManager> books,
                     std::shared_ptr<INode> downstream, Reader reader)
  : symbol_(std::move(symbol)),
    tick_(tick),
    levels_(levels),
    books_(std::move(books)),
    reader_(reader ? std::move(reader) : Reader{registryRead}),
    downstream_(std::move(downstream)) {}

void BookDepth::checkDataTick(const OrderBookManager* books, const std::string& symbol,
                              double tick) {
  if (!books) return;
  if (auto data = books->dataTickSize(symbol); data && !sameTick(tick, *data)) {
    throw std::runtime_error(
        "BookDepth: declared tick " + std::to_string(tick) + " for '" + symbol +
        "' disagrees with the tick the data set, " + std::to_string(*data) +
        " (ENC-1907: the tick is declared and checked, never inferred)");
  }
}

void BookDepth::refuse(const char* what, const std::string& detail) {
  refused_.fetch_add(1, std::memory_order_relaxed);
  if (!warned_.exchange(true, std::memory_order_relaxed))
    util::logger().log(util::LogLevel::Error, "BookDepth: sample refused",
                       {{"symbol", symbol_}, {"why", what}, {"detail", detail}});
}

std::function<void()> BookDepth::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};

  // The data's tick may arrive after the build (ITCH sets it on a symbol's
  // first message), so it is checked on every sample too.
  try {
    checkDataTick(books_.get(), symbol_, tick_);
  } catch (const std::exception& ex) {
    refuse("tick", ex.what());
    return {};
  }

  const bool asOf = asOf_.load(std::memory_order_acquire);
  const std::int64_t at = asOf ? clock.eventTimeNs : 0;

  // price index -> (bid size, ask size). A crossed book can hold one price on
  // both sides; it is one level of the heat map with both sizes.
  std::map<std::int64_t, std::pair<double, double>> ladder;
  for (int side = 0; side < 2; ++side) {
    const std::string prefix = side == 0 ? "ob.level.bid." : "ob.level.ask.";
    for (int n = 1; n <= levels_; ++n) {
      const std::string lv = prefix + std::to_string(n);
      const auto px = reader_(symbol_, lv + ".price", at);
      // Not answered (a time older than the provider keeps, no provider): the
      // book then is unknown, so nothing is emitted for this bucket.
      if (!px) return {};
      if (std::isnan(*px)) break;   // no level n: the side ends here
      const auto sz = reader_(symbol_, lv + ".size", at);
      if (!sz) return {};
      if (!std::isfinite(*px) || !std::isfinite(*sz)) {
        refuse("level", lv + " is not finite");
        return {};
      }
      const double q = *px / tick_;
      const auto idx = static_cast<std::int64_t>(std::llround(q));
      if (std::fabs(q - static_cast<double>(idx)) > kGridTolerance) {
        refuse("grid", lv + " price " + std::to_string(*px) +
                       " is not on the declared tick " + std::to_string(tick_));
        return {};
      }
      auto& cell = ladder[idx];
      (side == 0 ? cell.first : cell.second) += *sz;
    }
  }
  if (ladder.empty()) return {};

  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    ds = downstream_;
  }
  if (!ds) return {};

  std::vector<StreamValue> out;
  out.reserve(ladder.size());
  for (const auto& [idx, sizes] : ladder) {
    Record r;
    recordSet(r, "bidSize", sizes.first);
    recordSet(r, "askSize", sizes.second);
    StreamValue sv{symbol_, std::move(r), clock.bucketStartMs, clock.eventTimeNs, 0,
                   {}, clock.warm};
    // The clock's keys, with this node's `price` (a stale upstream entry of
    // that name would be taken as its value: StreamValue.hpp).
    for (const auto& k : clock.keys)
      if (k.name != "price") sv.keys.push_back(k);
    sv.keys.push_back(KeyValue{"price", OutputKeyScalar::ofFloat64(
                                            static_cast<double>(idx) * tick_)});
    out.push_back(std::move(sv));
  }
  return [ds = std::move(ds), out = std::move(out)]() {
    for (const auto& sv : out) ds->onValue(sv);
  };
}

void BookDepth::onValue(const StreamValue& sv) {
  if (auto deliver = bindAtClock(sv)) deliver();
}

void BookDepth::declareAsOfLookback(const AsOfDemand& demand) {
  if (demand.lookbackNs < 0) return;
  asOf_.store(true, std::memory_order_release);
}

void BookDepth::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
}

void registerBookDepthNode(std::function<std::shared_ptr<const OrderBookManager>()> books) {
  using engine::NodeTypeRegistry;

  NodeTypeRegistry::registerNodeType(BookDepth::kType,
    [books](const rapidjson::Value& v, const std::string& defaultStreamKey,
            const tree::Deps& /*deps*/, std::shared_ptr<INode> downstream)
        -> std::shared_ptr<INode> {
      const double tick   = tickOf(v);
      const int    levels = levelsOf(v);
      const std::string symbol = streamKeyOf(v, defaultStreamKey);
      if (symbol.empty()) throw std::runtime_error("BookDepth: no streamKey");
      auto mgr = books ? books() : nullptr;
      BookDepth::checkDataTick(mgr.get(), symbol, tick);
      return std::make_shared<BookDepth>(symbol, tick, levels, std::move(mgr),
                                         std::move(downstream));
    });

  // Keys: the clock's event-time key, plus `price`. A key flow rather than a
  // plain declaration, because the time grid is the clock's, not this node's.
  NodeTypeRegistry::declareKeyFlow(BookDepth::kType,
    [](const rapidjson::Value& v, const KeyFlowState& in, KeyFlowContext&,
       const std::string& path) {
      bool timed = false;
      for (const auto& k : in.keys) {
        if (k.eventTime) timed = true;
        if (k.name == "price")
          throw std::runtime_error("BookDepth at " + path +
                                   ": its input already carries a 'price' key");
      }
      if (!timed)
        throw std::runtime_error(
            "BookDepth at " + path + ": needs an event-time key above it (the child "
            "of a BucketTime): its records are keyed by (time, price), and a "
            "stream with no event-time key is unfillable (chart-fill SPEC D-l)");
      (void)levelsOf(v);   // refused here too, before anything is built
      const OutputKey price = priceKey(tickOf(v));
      validateOutputKey(price, "BookDepth at " + path);
      KeyFlowState out = in;
      out.keys.push_back(price);
      out.mayKeys.push_back(price);
      out.declaredAt = path;
      return out;
    });

  // Fill: replayable, no history of its own; what it reads is the `ob`
  // provider's, so the walk judges it by that declaration.
  NodeTypeRegistry::declareFill(BookDepth::kType,
    [](const rapidjson::Value& v, const util::Config&) {
      auto d = engine::FillDeclaration::replayableWith();
      // ONE read names the provider: the walk adds a provider's warm-up once
      // per key read, so listing every level key would multiply the book's.
      d.reads.emplace_back("ob.level.bid.1.price");
      if (auto s = v.FindMember("streamKey"); s != v.MemberEnd() && s->value.IsString())
        d.streams.emplace_back(s->value.GetString());
      d.tracksWarmth = true;   // each value carries its clock's bit
      return d;
    });
}

} // namespace krn::market
