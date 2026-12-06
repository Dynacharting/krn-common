#include "krn/market/BookDepth.hpp"

#include <cmath>
#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

#include <rapidjson/document.h>

#include "krn/AtomicStore.hpp"
#include "krn/KeyFlow.hpp"
#include "krn/OutputKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/market/BookProvider.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/NodeTypeRegistry.hpp"
#include "krn/util/Logger.hpp"

namespace krn::market {

namespace {

// A level's price is on the grid when price / tick is within this of a whole
// number, scaled by the quotient's magnitude (L10's rule): the book stores
// whole ticks of ITS tick and converts with one multiply, so a price on the
// declared grid is off it by rounding only. Also the tick comparison's
// relative tolerance.
constexpr double kGridTolerance = 1e-8;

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
                     std::shared_ptr<INode> downstream, Reader reader,
                     std::function<bool()> readsAsOf, Pin pin)
  : symbol_(std::move(symbol)),
    tick_(tick),
    levels_(levels),
    books_(std::move(books)),
    readsAsOf_(std::move(readsAsOf)),
    pin_(std::move(pin)),
    downstream_(std::move(downstream)) {
  // The default reader answers as of a time exactly when the `ob` provider
  // registered an as-of resolve; a given reader says so itself.
  if (reader) {
    reader_ = std::move(reader);
  } else {
    reader_ = registryRead;
    if (!readsAsOf_) readsAsOf_ = [] { return AtomicProviderRegistry::hasAsOf("ob"); };
    // ENC-1909: the book behind `ob` (the connector's) keeps as-of history,
    // so an as-of sample is pinned to it at the bind: the read at hand-out
    // answers what the book knew then, never what arrived since.
    if (!pin_ && books_ && books_->asOfRetentionNs() > 0) {
      const std::size_t depth = static_cast<std::size_t>(levels_);
      pin_ = [books = books_, depth](const std::string& sym) -> Reader {
        auto p = std::make_shared<PinnedBookRead>(books, sym, depth);
        return [p](const std::string&, const std::string& key,
                   std::int64_t asOfNs) -> std::optional<double> {
          try {
            return p->get(key, asOfNs);
          } catch (...) {
            return std::nullopt;   // older than kept: no answer, as tryResolveAsOf
          }
        };
      };
    }
  }
}

BookDepth::~BookDepth() { unsubscribe(); }

void BookDepth::unsubscribe() noexcept {
  std::vector<std::uint64_t> subs;
  {
    std::lock_guard<std::mutex> lk(mx_);
    subs.swap(subs_);
  }
  if (books_)
    for (auto id : subs) books_->unsubscribeAsOfChanges(symbol_, id);
}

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

std::optional<BookDepth::Ladder> BookDepth::sample(std::int64_t asOfNs, const Reader& read) {
  // The data's tick may arrive after the build (ITCH sets it on a symbol's
  // first message), so it is checked on every sample too.
  try {
    checkDataTick(books_.get(), symbol_, tick_);
  } catch (const std::exception& ex) {
    refuse("tick", ex.what());
    return std::nullopt;
  }

  // Is the book known then? Unanswered (older than the provider keeps, no
  // provider) or NaN (not readable: before the replay's first Clear) is no
  // answer at all, so nothing is emitted, rather than an empty ladder.
  const auto seq = read(symbol_, "ob.meta.seq", asOfNs);
  if (!seq || std::isnan(*seq)) return std::nullopt;

  // price index -> (bid size, ask size). A crossed book can hold one price on
  // both sides; it is one level of the heat map with both sizes.
  Ladder ladder;
  for (int side = 0; side < 2; ++side) {
    const std::string prefix = side == 0 ? "ob.level.bid." : "ob.level.ask.";
    for (int n = 1; n <= levels_; ++n) {
      const std::string lv = prefix + std::to_string(n);
      const auto px = read(symbol_, lv + ".price", asOfNs);
      if (!px) return std::nullopt;
      if (std::isnan(*px)) break;   // no level n: the side ends here
      const auto sz = read(symbol_, lv + ".size", asOfNs);
      if (!sz) return std::nullopt;
      if (!std::isfinite(*px) || !std::isfinite(*sz)) {
        refuse("level", lv + " is not finite");
        return std::nullopt;
      }
      // On the grid within a RELATIVE tolerance, as OrderBookManager's own
      // check (L10): the quotient's rounding error grows with its magnitude.
      const double q = *px / tick_;
      const double r = std::round(q);
      if (std::fabs(q - r) > kGridTolerance * std::max(1.0, std::fabs(q))) {
        refuse("grid", lv + " price " + std::to_string(*px) +
                       " is not on the declared tick " + std::to_string(tick_));
        return std::nullopt;
      }
      auto& cell = ladder[static_cast<std::int64_t>(r)];
      (side == 0 ? cell.first : cell.second) += *sz;
    }
  }
  return ladder;
}

void BookDepth::deliver(const StreamValue& clock, const Ladder& ladder) {
  std::vector<StreamValue> out;
  std::shared_ptr<INode> ds;
  {
    std::lock_guard<std::mutex> lk(mx_);
    ds = downstream_;
    if (!ds) return;

    auto make = [&](std::int64_t idx, double bid, double ask) {
      Record r;
      recordSet(r, "bidSize", bid);
      recordSet(r, "askSize", ask);
      StreamValue sv{symbol_, std::move(r), clock.bucketStartMs, clock.eventTimeNs, 0,
                     {}, clock.warm};
      // The clock's keys, with this node's `price` (a stale upstream entry of
      // that name would be taken as its value: StreamValue.hpp).
      for (const auto& k : clock.keys)
        if (k.name != "price") sv.keys.push_back(k);
      sv.keys.push_back(KeyValue{"price", OutputKeyScalar::ofFloat64(
                                              static_cast<double>(idx) * tick_)});
      out.push_back(std::move(sv));
    };

    // A bucket handed out again (re-fired for a straggler) withdraws every
    // level it emitted before and no longer has: a zero-size record at that
    // (time, price), the newer view of the key (D-g). An empty level and a
    // zero-size one are the same thing on the heat map.
    auto& emitted = emitted_[clock.bucketStartMs];
    std::set<std::int64_t> now;
    for (const auto& [idx, sizes] : ladder) now.insert(idx);
    std::set<std::int64_t> all = now;
    all.insert(emitted.begin(), emitted.end());
    for (std::int64_t idx : all) {
      auto it = ladder.find(idx);
      if (it != ladder.end()) make(idx, it->second.first, it->second.second);
      else                    make(idx, 0.0, 0.0);
    }
    emitted = std::move(now);
    // A bucket the clock can no longer re-send needs no record. Its floor
    // (ENC-1871) is the oldest time it may still sample as of, and it lies
    // INSIDE the oldest bucket still kept, after that bucket's start. The node
    // does not know the period, so a bucket is dropped only once the NEXT
    // remembered bucket starts at or before the floor: then it ends before
    // the floor. With no floor, a fixed bound.
    const std::int64_t floorNs = floor_ ? floor_->load() : kAsOfFloorUnset;
    while (emitted_.size() > 1) {
      const auto oldest = emitted_.begin();
      const auto next = std::next(oldest);
      const bool stale = floorNs != kAsOfFloorUnset
          ? next->first * 1'000'000 <= floorNs
          : emitted_.size() > kMaxKeptBuckets;
      if (!stale || oldest->first == clock.bucketStartMs) break;
      emitted_.erase(oldest);
    }
  }
  for (const auto& sv : out) ds->onValue(sv);
}

std::function<void()> BookDepth::bindAtClock(const StreamValue& clock) {
  if (stopping_.load(std::memory_order_acquire)) return {};
  auto self = std::static_pointer_cast<BookDepth>(shared_from_this());

  // AS OF EVENT TIME, the book is read when the bucket is handed out, not at
  // every bind: the answer as of the bucket's last event does not depend on
  // when it is asked, and the clock re-binds its open bucket on every tick
  // but hands out only the last bind. Without an as-of clock, the book is
  // read now, at the clock, like AtomicAccessor.
  // Deferred ONLY when the reader really answers as of a time: a provider
  // with no as-of resolve answers its newest state, and read at hand-out that
  // is the next bucket's book (look-ahead).
  const bool asOf = asOf_.load(std::memory_order_acquire);
  // ENC-1909: PINNED. The book is read at hand-out, but as known HERE, at
  // the bind: a change that arrives between the bucket's close and its
  // delivery is taken back out, so the records do not depend on when the
  // delivering thread runs. One that is at or before a time already bound
  // re-samples through the clock's watcher (declareAsOfLookback). Taking
  // the pin costs one journal-position read, so re-binding the open bucket
  // on every tick stays cheap; the ladder is built once, at delivery.
  if (asOf && pin_) {
    std::int64_t seen = newestBoundNs_.load(std::memory_order_relaxed);
    while (clock.eventTimeNs > seen &&
           !newestBoundNs_.compare_exchange_weak(seen, clock.eventTimeNs,
                                                 std::memory_order_acq_rel)) {
    }
    Reader pinned = pin_(symbol_);
    return [self, clock, pinned = std::move(pinned)]() {
      if (auto ladder = self->sample(clock.eventTimeNs, pinned)) self->deliver(clock, *ladder);
    };
  }
  if (asOf && readsAsOf_ && readsAsOf_()) {
    return [self, clock]() {
      if (auto ladder = self->sample(clock.eventTimeNs, self->reader_))
        self->deliver(clock, *ladder);
    };
  }
  auto ladder = sample(asOf ? clock.eventTimeNs : 0, reader_);
  if (!ladder) return {};
  return [self, clock, ladder = std::move(*ladder)]() { self->deliver(clock, ladder); };
}

void BookDepth::onValue(const StreamValue& sv) {
  if (auto deliver = bindAtClock(sv)) deliver();
}

void BookDepth::declareAsOfLookback(const AsOfDemand& demand) {
  if (demand.lookbackNs < 0) return;
  {
    std::lock_guard<std::mutex> lk(mx_);
    if (demand.floor) floor_ = demand.floor;
  }
  asOf_.store(true, std::memory_order_release);

  // ENC-1909: a pinned sample does not see a book change that arrives after
  // its bind. When that change is at or before a time this node has bound,
  // the clock is told, as the store tells it of a late write (ENC-1869): it
  // re-samples every kept bar whose last event is at or after the change
  // (pinned again, now knowing it) and re-takes the open bar's sample, and
  // the re-sent bars ride its next value. So a late book change reaches its
  // bars as an event-time-ordered fill would have read them, and the
  // in-order common case (a change newer than every bound time) costs one
  // atomic load. The callback runs on the changing thread with no book lock
  // held.
  if (!pin_ || !books_ || !demand.watcher || stopping_.load(std::memory_order_acquire)) return;
  std::weak_ptr<BookDepth> weak =
      std::static_pointer_cast<BookDepth>(shared_from_this());
  std::shared_ptr<AsOfWatcher> watcher = demand.watcher;
  const auto id = books_->subscribeAsOfChanges(symbol_,
      [weak, watcher](std::int64_t tsNs) {
        auto self = weak.lock();
        if (!self || self->stopping_.load(std::memory_order_acquire)) return;
        if (tsNs <= self->newestBoundNs_.load(std::memory_order_acquire))
          (void)watcher;  // FALSIFY watcher->onVersionWritten(tsNs);
      });
  std::lock_guard<std::mutex> lk(mx_);
  subs_.push_back(id);
}

void BookDepth::shutdown() noexcept {
  stopping_.store(true, std::memory_order_release);
  unsubscribe();
  std::lock_guard<std::mutex> lk(mx_);
  downstream_.reset();
  emitted_.clear();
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
      // Several values per time key (one per level): a node keeping one
      // value per bucket key (TumblingWindow, a second BucketTime's sampler,
      // Worker) would take them for re-sends and keep one (ENC-1840).
      out.memberwiseAt = "BookDepth at " + path;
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
