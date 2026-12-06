// ENC-1907: the market plugin's BookDepth node — book depth keyed by
// (time, price level), for the depth heat map. Chart-fill SPEC
// specs/2026-12-01-chart-fill/SPEC.md D-k (the (H) case), D-l, D-u, §5.
//
//   * Keys: BucketTime{child: BookDepth} reports `time` (the clock's) and
//     `price` (FLOAT64, grid = the declared tick, FULL).
//   * Build refusals: no event-time key above it, a bad tick or level count,
//     a declared tick the data's tick disagrees with.
//   * The real book: through the plugin's BookProvider, the best N levels per
//     side, ascending by price, sizes per side; off-grid and tick mismatches
//     refuse the whole sample.
//   * Live = fill: through a real Dispatcher, with an `ob` provider that
//     answers as of event time (the contract ENC-1894 implements on the real
//     book), the depth live with stragglers equals the event-time-ordered
//     fill, record for record, byte for byte; a provider with no as-of read
//     shows the look-ahead the as-of read removes.
//   * Fill walk: unfillable while `ob` is (ENC-1894), naming the provider and
//     never the node; fillable, from `mbo`, once `ob` is declared replayable
//     with an as-of read.
//
// Cases that replace the process-wide `ob` provider or register a fresh
// connector run in a child process (EXPECT_EXIT), as MarketFillDeclarationTest.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/Event.hpp"
#include "krn/FunctionMap.hpp"
#include "krn/NodeRegistry.hpp"
#include "krn/OutputKey.hpp"
#include "krn/StreamValue.hpp"
#include "krn/TreeBuilder.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/Fillability.hpp"
#include "krn/engine/Registries.hpp"
#include "krn/market/BookDepth.hpp"
#include "krn/market/BookProvider.hpp"
#include "krn/market/MarketConnector.hpp"
#include "krn/nodes/Responder.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/runtime/ShutdownCoordinator.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"

#include <boost/asio/io_context.hpp>
#include <gtest/gtest.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <tuple>
#include <variant>
#include <vector>

using namespace krn;

namespace {

constexpr std::int64_t kMsNs  = 1'000'000;
constexpr std::int64_t kT0Ms  = 1'789'862'400'000LL;   // a UTC midnight
constexpr std::int64_t kNsPerSec = 1'000'000'000;

rapidjson::Document parse(const std::string& json) {
  rapidjson::Document d;
  d.Parse(json.c_str());
  EXPECT_FALSE(d.HasParseError()) << json;
  return d;
}

std::string depthRequest(const std::string& sym, const std::string& extra,
                         const char* clock = "BucketTime") {
  return R"({"key":1,"streamKey":")" + sym + R"(","field":"price","node":{"type":")" +
         clock + R"(","ms":60000,"latenessMs":600000,"child":{"type":"BookDepth")" +
         extra + "}}}";
}

double field(const StreamValue& sv, const char* name) {
  const auto* r = std::get_if<Record>(&sv.value);
  if (!r) return std::nan("");
  const ArgType* v = recordFind(*r, name);
  const double* d = v ? std::get_if<double>(v) : nullptr;
  return d ? *d : std::nan("");
}

std::optional<double> keyOf(const StreamValue& sv, const char* name) {
  for (const auto& k : sv.keys)
    if (k.name == name)
      return k.value.arm == OutputKeyScalar::Arm::Float64 ? k.value.f64
                                                          : static_cast<double>(k.value.i64);
  return std::nullopt;
}

// A collecting downstream for direct node tests.
struct Sink final : INode {
  std::vector<StreamValue> got;
  void onValue(const StreamValue& sv) override { got.push_back(sv); }
  void shutdown() noexcept override {}
};

StreamValue clockAt(std::int64_t ms) {
  StreamValue c;
  c.symbol = "X";
  c.value = 0.0;
  c.bucketStartMs = (kT0Ms + ms) / 60'000 * 60'000;
  c.eventTimeNs = (kT0Ms + ms) * kMsNs;
  c.warm = true;
  return c;
}

} // namespace

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

// ACCEPTANCE (keys): the depth tree reports (time, price). `time` is the
// clock's event-time key; `price` is FLOAT64, ORDERED, grid = the declared
// tick, FULL, with no compact form (the base is the view manifest's).
TEST(BookDepthKeys, BucketTimeOverBookDepthIsKeyedByTimeAndPrice) {
  auto d = parse(depthRequest("NVDA", R"(,"tick":0.01,"levels":5)"));
  const auto keys = tree::resolveOutputKeys(d);
  ASSERT_EQ(keys.size(), 2u);
  EXPECT_EQ(keys[0], OutputKey::eventTimeBucket(60000));
  EXPECT_EQ(keys[1].name, "price");
  EXPECT_EQ(keys[1].dtype, OutputKey::Dtype::Float64);
  EXPECT_EQ(keys[1].kind, OutputKey::Kind::Ordered);
  ASSERT_TRUE(keys[1].grid.has_value());
  EXPECT_EQ(*keys[1].grid, OutputKeyScalar::ofFloat64(0.01));
  EXPECT_FALSE(keys[1].eventTime);
  EXPECT_EQ(keys[1].form, OutputKey::Form::Full);
  EXPECT_FALSE(keys[1].compact.has_value());

  rapidjson::StringBuffer buf;
  rapidjson::Writer<rapidjson::StringBuffer> w(buf);
  writeOutputKeysJson(w, keys);
  EXPECT_NE(std::string(buf.GetString()).find(
                R"({"name":"price","dtype":"STREAM_KEY_DTYPE_FLOAT64","kind":"STREAM_KEY_KIND_ORDERED",)"
                R"("grid":{"float64Value":0.01},"encoding":{"form":"STREAM_KEY_ENCODING_FORM_FULL"}})"),
            std::string::npos)
      << buf.GetString();
}

// A depth with no event-time key above it is refused at build: under a bare
// Listener, or an Interval (which stamps no bucket).
TEST(BookDepthKeys, NoEventTimeKeyAboveItIsRefused) {
  const std::string bare =
      R"({"key":1,"streamKey":"NVDA","field":"price","node":{"type":"BookDepth","tick":0.01}})";
  for (const std::string& json : {bare, depthRequest("NVDA", R"(,"tick":0.01)", "Interval")}) {
    auto d = parse(json);
    try {
      (void)tree::resolveOutputKeys(d);
      ADD_FAILURE() << "built with no event-time key: " << json;
    } catch (const std::runtime_error& ex) {
      EXPECT_NE(std::string(ex.what()).find("needs an event-time key"), std::string::npos)
          << ex.what();
    }
  }
}

TEST(BookDepthKeys, BadSpecsAreRefused) {
  const std::pair<std::string, const char*> bad[] = {
    {"", "'tick'"},
    {R"(,"tick":0)", "'tick' must be"},
    {R"(,"tick":-0.01)", "'tick' must be"},
    {R"(,"tick":"0.01")", "'tick'"},
    {R"(,"tick":0.01,"levels":0)", "'levels'"},
    {R"(,"tick":0.01,"levels":1001)", "'levels'"},
    {R"(,"tick":0.01,"levels":2.5)", "'levels'"},
  };
  for (const auto& [extra, needle] : bad) {
    auto d = parse(depthRequest("NVDA", extra));
    try {
      (void)tree::resolveOutputKeys(d);
      ADD_FAILURE() << "accepted: " << extra;
    } catch (const std::runtime_error& ex) {
      EXPECT_NE(std::string(ex.what()).find(needle), std::string::npos) << ex.what();
    }
  }
}

// ---------------------------------------------------------------------------
// The real book, through the plugin's BookProvider
// ---------------------------------------------------------------------------

namespace {

struct RealBook {
  std::shared_ptr<OrderBookManager> books = std::make_shared<OrderBookManager>();
  market::BookProvider provider;
  explicit RealBook(double tick) {
    books->setTickSize("DPTH", tick);
    provider = market::makeBookProvider(books);
  }
  market::BookDepth::Reader reader() const {
    auto p = provider;
    return [p](const std::string& s, const std::string& k, std::int64_t)
               -> std::optional<double> { return p.get(s, k); };
  }
};

} // namespace

// The best N levels per side, one record per price level in ascending price
// order, bid and ask size, price keyed in the symbol's units on the grid.
TEST(BookDepthRealBook, BestLevelsPerSideAscendingWithSizes) {
  RealBook b(0.01);
  std::uint64_t id = 1;
  for (int i = 0; i < 6; ++i) {
    ASSERT_TRUE(b.books->onAdd("DPTH", id++, Side::Bid, 100.00 - 0.01 * i, 100 + i, 0));
    ASSERT_TRUE(b.books->onAdd("DPTH", id++, Side::Ask, 100.02 + 0.01 * i, 200 + i, 0));
  }
  ASSERT_TRUE(b.books->onAdd("DPTH", id++, Side::Bid, 100.00, 5, 0));   // same level: 105

  auto sink = std::make_shared<Sink>();
  auto node = std::make_shared<market::BookDepth>("DPTH", 0.01, 4, b.books, sink, b.reader());
  node->onValue(clockAt(30'000));
  ASSERT_EQ(sink->got.size(), 8u);
  std::vector<double> prices;
  for (const auto& sv : sink->got) {
    auto p = keyOf(sv, "price");
    ASSERT_TRUE(p.has_value());
    prices.push_back(*p);
    EXPECT_EQ(sv.bucketStartMs, clockAt(30'000).bucketStartMs);
    EXPECT_EQ(sv.eventTimeNs, clockAt(30'000).eventTimeNs);
    EXPECT_TRUE(sv.warm);
    EXPECT_EQ(sv.symbol, "DPTH");
  }
  EXPECT_TRUE(std::is_sorted(prices.begin(), prices.end()));
  // 99.97, 99.98, 99.99, 100.00 | 100.02 .. 100.05, each exactly n * 0.01.
  const std::int64_t want[] = {9997, 9998, 9999, 10000, 10002, 10003, 10004, 10005};
  for (std::size_t i = 0; i < 8; ++i)
    EXPECT_EQ(prices[i], static_cast<double>(want[i]) * 0.01) << i;
  EXPECT_EQ(field(sink->got[3], "bidSize"), 105.0);   // 100.00: 100 + 5
  EXPECT_EQ(field(sink->got[3], "askSize"), 0.0);
  EXPECT_EQ(field(sink->got[0], "bidSize"), 103.0);   // 99.97
  EXPECT_EQ(field(sink->got[4], "askSize"), 200.0);   // 100.02
  EXPECT_EQ(field(sink->got[4], "bidSize"), 0.0);
  EXPECT_EQ(node->refusedSamples(), 0u);
}

// A book with fewer levels than asked emits what it has; an empty book emits
// nothing at all.
TEST(BookDepthRealBook, ShortAndEmptyBooks) {
  RealBook b(0.01);
  auto sink = std::make_shared<Sink>();
  auto node = std::make_shared<market::BookDepth>("DPTH", 0.01, 50, b.books, sink, b.reader());
  node->onValue(clockAt(1'000));
  EXPECT_TRUE(sink->got.empty());
  ASSERT_TRUE(b.books->onAdd("DPTH", 1, Side::Ask, 50.10, 7, 0));
  node->onValue(clockAt(2'000));
  ASSERT_EQ(sink->got.size(), 1u);
  EXPECT_EQ(*keyOf(sink->got[0], "price"), 5010.0 * 0.01);
  EXPECT_EQ(field(sink->got[0], "askSize"), 7.0);
}

// The tick is checked against the data, on every sample: a data tick that
// disagrees, or a level off the declared grid, refuses the WHOLE sample.
TEST(BookDepthRealBook, TickMismatchAndOffGridRefuseTheSample) {
  {
    RealBook b(0.01);   // the data says 0.01
    ASSERT_TRUE(b.books->onAdd("DPTH", 1, Side::Bid, 10.00, 1, 0));
    auto sink = std::make_shared<Sink>();
    auto node = std::make_shared<market::BookDepth>("DPTH", 0.05, 10, b.books, sink, b.reader());
    node->onValue(clockAt(1'000));
    EXPECT_TRUE(sink->got.empty());
    EXPECT_EQ(node->refusedSamples(), 1u);
    EXPECT_THROW(market::BookDepth::checkDataTick(b.books.get(), "DPTH", 0.05),
                 std::runtime_error);
    EXPECT_NO_THROW(market::BookDepth::checkDataTick(b.books.get(), "DPTH", 0.01));
    EXPECT_NO_THROW(market::BookDepth::checkDataTick(b.books.get(), "NONE", 0.05));
  }
  {
    // No data tick (the Databento L1 path: the default 1e-4), and a level on
    // 0.05's grid beside one off it: the grid check refuses the sample.
    auto books = std::make_shared<OrderBookManager>();
    auto provider = market::makeBookProvider(books);
    ASSERT_TRUE(books->onAdd("DPTH", 1, Side::Bid, 10.00, 1, 0));
    ASSERT_TRUE(books->onAdd("DPTH", 2, Side::Bid, 9.99, 1, 0));
    auto sink = std::make_shared<Sink>();
    auto node = std::make_shared<market::BookDepth>("DPTH", 0.05, 10, books, sink,
        [provider](const std::string& s, const std::string& k, std::int64_t)
            -> std::optional<double> { return provider.get(s, k); });
    node->onValue(clockAt(1'000));
    EXPECT_TRUE(sink->got.empty());
    EXPECT_EQ(node->refusedSamples(), 1u);
    // On a 0.01 grid the same book is accepted, at the default data tick.
    auto ok = std::make_shared<market::BookDepth>("DPTH", 0.01, 10, books, sink,
        [provider](const std::string& s, const std::string& k, std::int64_t)
            -> std::optional<double> { return provider.get(s, k); });
    ok->onValue(clockAt(1'000));
    EXPECT_EQ(sink->got.size(), 2u);
    EXPECT_EQ(ok->refusedSamples(), 0u);
  }
}

// A crossed book's shared price is one level carrying both sizes; a level the
// reader cannot answer (nullopt: older than the provider keeps) drops the
// whole sample rather than emitting part of a ladder.
TEST(BookDepthRealBook, CrossedLevelMergesAndAnUnansweredReadDropsTheSample) {
  std::map<std::string, double> book{
      {"ob.meta.seq", 1},
      {"ob.level.bid.1.price", 10.00}, {"ob.level.bid.1.size", 3},
      {"ob.level.ask.1.price", 10.00}, {"ob.level.ask.1.size", 4},
      {"ob.level.ask.2.price", 10.01}, {"ob.level.ask.2.size", 5}};
  bool answer = true;
  auto reader = [&](const std::string&, const std::string& k, std::int64_t)
      -> std::optional<double> {
    if (!answer) return std::nullopt;
    auto it = book.find(k);
    return it == book.end() ? std::nan("") : it->second;
  };
  auto sink = std::make_shared<Sink>();
  auto node = std::make_shared<market::BookDepth>("DPTH", 0.01, 5, nullptr, sink, reader);
  node->onValue(clockAt(1'000));
  ASSERT_EQ(sink->got.size(), 2u);
  EXPECT_EQ(field(sink->got[0], "bidSize"), 3.0);
  EXPECT_EQ(field(sink->got[0], "askSize"), 4.0);
  answer = false;
  sink->got.clear();
  node->onValue(clockAt(2'000));
  EXPECT_TRUE(sink->got.empty());

  // The same bucket handed out again without the 10.01 level: it is
  // withdrawn with a zero-size record (the newer view of that key).
  answer = true;
  book.erase("ob.level.ask.2.price");
  node->onValue(clockAt(3'000));
  ASSERT_EQ(sink->got.size(), 2u);
  EXPECT_EQ(field(sink->got[0], "askSize"), 4.0);
  EXPECT_EQ(*keyOf(sink->got[1], "price"), 1001.0 * 0.01);
  EXPECT_EQ(field(sink->got[1], "bidSize"), 0.0);
  EXPECT_EQ(field(sink->got[1], "askSize"), 0.0);
  // A new bucket withdraws nothing of the old one's.
  sink->got.clear();
  node->onValue(clockAt(61'000));
  EXPECT_EQ(sink->got.size(), 1u);

  // An unreadable book (no `ob.meta.seq`: before the replay's first Clear) is
  // no answer, never an empty ladder that would withdraw every level.
  book.erase("ob.meta.seq");
  sink->got.clear();
  node->onValue(clockAt(62'000));
  EXPECT_TRUE(sink->got.empty());
}

// Several values per time key: a window after the depth would keep one level
// per bucket, so it is refused at build (member-wise, ENC-1840).
TEST(BookDepthKeys, AWindowAfterTheDepthIsRefused) {
  const std::string depth =
      R"({"type":"BucketTime","ms":60000,"child":{"type":"BookDepth","tick":0.01}})";
  for (const std::string& after :
       {std::string(R"({"type":"TumblingWindow","periodMs":300000})"),
        std::string(R"({"type":"Field","name":"bidSize"},{"type":"TumblingWindow","periodMs":300000})")}) {
    auto d = parse(R"({"key":1,"streamKey":"NVDA","field":"price","pipeline":[)" + depth +
                   "," + after + "]}");
    try {
      (void)tree::resolveOutputKeys(d);
      ADD_FAILURE() << "a window after BookDepth built: " << after;
    } catch (const std::runtime_error& ex) {
      EXPECT_NE(std::string(ex.what()).find("BookDepth"), std::string::npos) << ex.what();
    }
  }
}

// ---------------------------------------------------------------------------
// Live = fill, through a real Dispatcher, with an as-of `ob` provider
// ---------------------------------------------------------------------------

namespace {

// One input event: a book version (the whole ladder after a change) or a
// trade, both at an event time. The book is versioned by EVENT time, as the
// contract ENC-1894 implements: an as-of read answers the newest version at
// or before the time, whatever order the versions arrived in.
struct Ev {
  bool         book;
  std::int64_t ms;
  double       px;        // trade price, or the ladder's mid
  double       sz;        // trade volume, or the ladder's base size
};

using Ladder = std::map<std::string, double>;   // ob.level.* key -> value

Ladder ladderOf(double mid, double base) {
  Ladder l;
  l["ob.meta.seq"] = 1;
  for (int i = 1; i <= 4; ++i) {
    l["ob.level.bid." + std::to_string(i) + ".price"] = mid - 0.01 * i;
    l["ob.level.bid." + std::to_string(i) + ".size"]  = base + i;
    l["ob.level.ask." + std::to_string(i) + ".price"] = mid + 0.01 * i;
    l["ob.level.ask." + std::to_string(i) + ".size"]  = base * 2 + i;
  }
  return l;
}

struct VersionedBook {
  std::map<std::int64_t, Ladder> byTimeNs;   // event time -> ladder
  std::int64_t lastArrivedNs = 0;            // the newest version to ARRIVE
  void apply(std::int64_t ns, Ladder l) {
    byTimeNs[ns] = std::move(l);
    lastArrivedNs = ns;
  }
  static double lookup(const Ladder& l, const std::string& key) {
    auto it = l.find(key);
    return it == l.end() ? std::nan("") : it->second;
  }
};

// Ticks every 7 s for 20 minutes; the book changes every 5 s, its ladder
// walking with the price, so every bucket's last book differs from the next
// bucket's first.
std::vector<Ev> orderedEvents() {
  std::vector<Ev> out;
  double px = 100.00;
  for (std::int64_t ms = 0; ms < 20 * 60'000; ms += 1'000) {
    if (ms % 5'000 == 0) {
      px = std::round((px + ((ms / 5'000) % 5 == 2 ? -0.03 : 0.02)) * 100.0) / 100.0;
      out.push_back(Ev{true, ms, px, 10.0 + static_cast<double>((ms / 5'000) % 7)});
    }
    if (ms % 7'000 == 0) out.push_back(Ev{false, ms, px, 1.0 + static_cast<double>(ms % 13)});
  }
  return out;
}

// Arrival order: event `i` moved `delays[i]` events later.
std::vector<Ev> arrivalOrder(const std::vector<Ev>& ordered,
                             const std::map<std::size_t, std::size_t>& delays) {
  std::vector<std::pair<double, Ev>> keyed;
  for (std::size_t i = 0; i < ordered.size(); ++i) {
    auto d = delays.find(i);
    keyed.emplace_back(static_cast<double>(i) +
                           (d == delays.end() ? 0.0 : static_cast<double>(d->second) + 0.5),
                       ordered[i]);
  }
  std::stable_sort(keyed.begin(), keyed.end(),
                   [](const auto& a, const auto& b) { return a.first < b.first; });
  std::vector<Ev> out;
  for (auto& [at, e] : keyed) out.push_back(e);
  return out;
}

// What a consumer keeps: per (time, price), the record with the highest
// watermark (D-g), serialized exactly as received.
using Cells = std::map<std::pair<std::int64_t, double>, std::pair<std::int64_t, std::string>>;

std::string bytesOf(const StreamValue& sv) {
  std::ostringstream o;
  o.precision(17);
  o << sv.symbol << '|' << sv.bucketStartMs << '|' << sv.eventTimeNs << '|' << sv.warm;
  for (const auto& k : sv.keys)
    o << '|' << k.name << '=' << (k.value.arm == OutputKeyScalar::Arm::Float64
                                      ? std::to_string(k.value.f64) + "/" +
                                            std::to_string(std::bit_cast<std::uint64_t>(k.value.f64))
                                      : std::to_string(k.value.i64));
  o << "|bid=" << field(sv, "bidSize") << "|ask=" << field(sv, "askSize");
  return o.str();
}

int bad = 0;
void fail(const std::string& what) {
  ++bad;
  std::fprintf(stderr, "FAIL %s\n", what.c_str());
}

// Registers `book` as the `ob` provider (as-of read iff `asOf`), builds the
// depth tree on a fresh Dispatcher, feeds `events` in the order given and
// returns the merged cells. The trade clock is the raw `price` field.
Cells runDepth(const std::vector<Ev>& events, bool asOf) {
  // This `ob` is not the bootstrap connector's book: nodes read through it.
  market::MarketConnector::forgetBookDepthBooksForTest();
  auto book = std::make_shared<VersionedBook>();
  AtomicProviderRegistry::ProviderFn latest =
      [book](const std::string&, const std::string& key) -> double {
        if (book->byTimeNs.empty()) return std::nan("");
        return VersionedBook::lookup(book->byTimeNs.at(book->lastArrivedNs), key);
      };
  AtomicProviderRegistry::AsOfProviderFn at =
      [book](const std::string&, const std::string& key, std::int64_t ns) -> double {
        auto it = book->byTimeNs.upper_bound(ns);
        if (it == book->byTimeNs.begin()) throw std::runtime_error("older than kept");
        return VersionedBook::lookup(std::prev(it)->second, key);
      };
  AtomicProviderRegistry::registerNamespace("ob", latest,
                                            asOf ? at : AtomicProviderRegistry::AsOfProviderFn{},
                                            engine::ComponentFillFn{});

  AtomicStore store;
  Dispatcher disp(nullptr, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  Cells cells;
  std::size_t keyless = 0;
  auto responder = std::make_shared<nodes::Responder>(
      [&cells, &keyless](const server::RequestKey&, const StreamValue& sv) {
        auto p = keyOf(sv, "price");
        if (!p || sv.keys.size() != 2) { ++keyless; return; }
        const auto cell = std::make_pair(sv.bucketStartMs, *p);
        auto it = cells.find(cell);
        if (it == cells.end() || sv.watermarkNs > it->second.first)
          cells[cell] = {sv.watermarkNs, bytesOf(sv)};
      },
      server::RequestKey{1});
  auto d = parse(depthRequest("DPTH", R"(,"tick":0.01,"levels":3)"));
  auto built = tree::buildForRequest(d, deps, responder);
  for (const Ev& e : events) {
    const std::int64_t ns = (kT0Ms + e.ms) * kMsNs;
    if (e.book) {
      book->apply(ns, ladderOf(e.px, e.sz));
      continue;
    }
    auto payload = std::make_shared<rapidjson::Document>();
    payload->SetObject();
    auto& a = payload->GetAllocator();
    payload->AddMember("price", rapidjson::Value(e.px), a);
    payload->AddMember("volume", rapidjson::Value(e.sz), a);
    Event ev;
    ev.type = "tick";
    ev.symbol = "DPTH";
    ev.payload = payload;
    ev.eventTimeNs = ns;
    disp.onTick(ev);
  }
  for (auto& n : built.keepAlive) if (n) n->shutdown();
  if (built.head) built.head->shutdown();
  if (keyless) fail(std::to_string(keyless) + " values reached the Responder without (time, price)");
  return cells;
}

[[noreturn]] void runLiveEqualsFill() {
  const auto ordered = orderedEvents();
  // Stragglers: book versions and trades arriving late, some across a bucket
  // boundary.
  std::map<std::size_t, std::size_t> delays{{9, 3}, {30, 6}, {31, 2}, {77, 9}, {120, 4},
                                            {151, 11}, {200, 5}, {260, 7}};
  // The ordinary straggler that moves a ladder: a bucket's LAST trade arriving
  // after the next bucket's first, so the bucket is handed out, then re-fired
  // as of a later time with a different book (found in review). Every third
  // bucket's last trade arrives 4 events late.
  std::size_t lastTradeStragglers = 0;
  for (std::size_t i = 0; i + 1 < ordered.size(); ++i) {
    if (ordered[i].book || delays.count(i)) continue;
    std::size_t j = i + 1;
    while (j < ordered.size() && ordered[j].book) ++j;
    if (j < ordered.size() && ordered[j].ms / 60'000 != ordered[i].ms / 60'000 &&
        (ordered[i].ms / 60'000) % 3 == 0) {
      delays[i] = 4;
      ++lastTradeStragglers;
    }
  }
  if (lastTradeStragglers < 5) fail("too few last-trade stragglers");
  // And one near the edge of the lateness (600 s): bucket 0's last trade (56 s)
  // arrives once the clock is at 616 s, so the clock's floor lies inside bucket
  // 0. Its remembered levels must still be there to withdraw (found in review:
  // pruning by bucket START dropped them).
  {
    std::size_t i56 = ordered.size(), i616 = ordered.size();
    for (std::size_t i = 0; i < ordered.size(); ++i) {
      if (!ordered[i].book && ordered[i].ms == 56'000) i56 = i;
      if (i616 == ordered.size() && ordered[i].ms >= 616'000) i616 = i;
    }
    if (i56 == ordered.size() || i616 == ordered.size()) fail("lost the 56 s / 616 s events");
    else delays[i56] = i616 - i56;
  }
  const auto live = arrivalOrder(ordered, delays);
  const Cells fill  = runDepth(ordered, /*asOf=*/true);
  Cells liveC = runDepth(live, /*asOf=*/true);

  // Compared on the merged view state (ruled on ENC-1907, 2026-12-02): a zero
  // cell equals an empty one.
  // A level a re-fire withdrew is a zero-size record: no depth, the same as a
  // level the fill never emitted. Live must have some (else the stragglers
  // moved no ladder), the fill none.
  std::size_t withdrawn = 0;
  for (auto it = liveC.begin(); it != liveC.end();)
    if (it->second.second.find("|bid=0|ask=0") != std::string::npos) {
      it = liveC.erase(it);
      ++withdrawn;
    } else {
      ++it;
    }
  if (withdrawn == 0) fail("no live level was withdrawn: the stragglers moved no ladder");
  for (const auto& [cell, rec] : fill)
    if (rec.second.find("|bid=0|ask=0") != std::string::npos) fail("the fill withdrew a level");

  // 19 closed one-minute buckets (the 20th never closes), 6 levels each.
  if (fill.size() < 19 * 6) fail("fill has " + std::to_string(fill.size()) + " cells");
  if (fill.size() != liveC.size())
    fail("live has " + std::to_string(liveC.size()) + " cells, fill " + std::to_string(fill.size()));
  for (const auto& [cell, rec] : fill) {
    auto it = liveC.find(cell);
    if (it == liveC.end()) {
      fail("live lacks cell t=" + std::to_string(cell.first) + " p=" + std::to_string(cell.second));
      continue;
    }
    if (it->second.second != rec.second)
      fail("cell differs:\n  live " + it->second.second + "\n  fill " + rec.second);
  }

  // Each bucket is the book as of its LAST event: in bucket 0 the last trade
  // is at 56 s and the last book version at 55 s. The version at 60 s is the
  // next bucket's, and it arrives before the 63 s trade that closes bucket 0:
  // a read of the newest book there is look-ahead.
  const Ev* asOf55 = nullptr;
  const Ev* at60 = nullptr;
  for (const Ev& e : ordered) {
    if (e.book && e.ms == 55'000) asOf55 = &e;
    if (e.book && e.ms == 60'000) at60 = &e;
  }
  if (!asOf55 || !at60) fail("the scenario lost its 55 s / 60 s book versions");
  else {
    const std::int64_t b0 = kT0Ms / 60'000 * 60'000;
    auto cellOf = [b0](double px) {
      return std::make_pair(b0, static_cast<double>(std::llround(px / 0.01)) * 0.01);
    };
    const double want = ladderOf(asOf55->px, asOf55->sz).at("ob.level.bid.1.price");
    if (!fill.count(cellOf(want)))
      fail("bucket 0 lacks the as-of bid level " + std::to_string(want));
    else if (fill.at(cellOf(want)).second.find(
                 "|bid=" + std::to_string(static_cast<int>(asOf55->sz + 1)) + "|") ==
             std::string::npos)
      fail("bucket 0's best bid size is not the 55 s book's: " + fill.at(cellOf(want)).second);
    // The 60 s book's top ask is a different price, and bucket 0 must not
    // hold it unless the 55 s book does too.
    const Ladder a55 = ladderOf(asOf55->px, asOf55->sz);
    const double ahead = ladderOf(at60->px, at60->sz).at("ob.level.ask.1.price");
    bool in55 = false;
    for (int i = 1; i <= 3; ++i)
      if (cellOf(a55.at("ob.level.ask." + std::to_string(i) + ".price")) == cellOf(ahead) ||
          cellOf(a55.at("ob.level.bid." + std::to_string(i) + ".price")) == cellOf(ahead))
        in55 = true;
    if (!in55 && fill.count(cellOf(ahead)))
      fail("bucket 0 holds a level only the 60 s book has: look-ahead");
  }

  // Control. In event-time order BucketTime samples its child at every tick
  // and hands out the bucket's last sample, so a latest-state read equals the
  // as-of one there. With stragglers it does not: a bucket re-fired for a
  // late trade re-reads the newest book to ARRIVE, a later bucket's
  // (look-ahead), so live differs from the fill. That is what the as-of read
  // removes, and it shows the test exercises it.
  if (runDepth(ordered, /*asOf=*/false) != fill)
    fail("in event-time order a latest-state read should equal the as-of fill");
  if (runDepth(live, /*asOf=*/false) == fill)
    fail("a latest-state provider under stragglers equalled the fill: the as-of path is untested");

  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

// ACCEPTANCE (live = fill): with stragglers live equals the event-time-ordered
// fill, cell for cell, byte for byte; the latest-state control differs.
TEST(BookDepthLiveFillDeathTest, LiveWithStragglersEqualsTheFillByteForByte) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(runLiveEqualsFill(), ::testing::ExitedWithCode(0), "");
}

// ---------------------------------------------------------------------------
// Fill walk and the data-tick build refusal, on a fresh connector
// ---------------------------------------------------------------------------

namespace {

bool refusedBy(const engine::FillAnalysis& a, const std::string& culprit,
               const std::string& reasonPart) {
  for (const auto& r : a.refusals)
    if (r.culprit == culprit && r.reason.find(reasonPart) != std::string::npos) return true;
  return false;
}

std::string describe(const engine::FillAnalysis& a) {
  std::string s;
  for (const auto& r : a.refusals) s += "\n  [" + r.culprit + "] at '" + r.path + "': " + r.reason;
  return s.empty() ? std::string(" (no refusals)") : s;
}

[[noreturn]] void runFillAndTick() {
  util::Config cfg;
  AtomicStore store;
  rt::ThreadPool pool(1);
  Dispatcher dispatcher(&pool, &store);
  boost::asio::io_context ioc;
  rt::ShutdownCoordinator shutdown;
  engine::EngineRegistries regs{
    &cfg, &pool, &store, &dispatcher, &shutdown, &ioc,
    &engine::EventTypeRegistry::singleton(),
    &engine::EventComputerRegistry::singleton(),
    &engine::NodeTypeRegistry::singleton(),
    &engine::IngressRegistry::singleton(),
    &engine::ConfigNamespaceRegistry::singleton(),
    &AtomicProviderRegistry::singleton(),
    &FunctionMap::instance(),
    &util::logger(),
    &engine::ProtocolIngressRegistry::singleton(),
  };
  engine::EventComputerRegistry::clear();
  registerBuiltinNodeTypes();
  market::MarketConfig marketCfg;
  market::MarketConnector connector(marketCfg);
  connector.registerWith(regs);

  const std::string tree = depthRequest("NVDA", R"(,"tick":0.01,"levels":50,"streamKey":"NVDA")");
  auto analyze = [&cfg](const std::string& json) {
    rapidjson::Document d;
    d.Parse(json.c_str());
    return engine::analyzeFill(d, cfg);
  };

  // The plugin's own `ob` reads as of event time and is replayable
  // (ENC-1894): the depth tree is fillable from `mbo`, with the book's
  // warm-up and the bucket's period, and the node adds nothing of its own.
  const std::int64_t bookSpan = std::int64_t(marketCfg.bookWarmupHours) * 3600 * kNsPerSec;
  if (!AtomicProviderRegistry::hasAsOf("ob")) fail("the plugin's ob provider has no as-of read");
  const auto then = analyze(tree);
  if (!then.fillable()) fail("depth tree should be fillable:" + describe(then));
  // `trades` comes from the market tick computer, which the walk judges for
  // every tree; krn-data's planner reads `book_events` only for this union
  // (trades are derived from MBO, L1Planner.hpp).
  if (then.l1Sources != std::set<std::string>{"mbo", "trades"})
    fail("depth tree's L1 union should be {mbo, trades}");
  if (then.warmup.spanNs != bookSpan + 60 * kNsPerSec)
    fail("depth tree's warm-up span: want book + 60 s, got " + std::to_string(then.warmup.spanNs));

  // Control: the same provider WITHOUT an as-of read (what `ob` was before
  // ENC-1894) makes the tree unfillable, naming the provider, never the node
  // (krn ENC-1892): the node's fillability is exactly the provider's.
  AtomicProviderRegistry::registerNamespace("ob",
      [](const std::string&, const std::string&) { return std::nan(""); },
      engine::ComponentFillFn{[bookSpan](const util::Config&) {
        engine::HistoryDepth h;
        h.spanNs = bookSpan;
        return engine::FillDeclaration::replayableWith(h).readingL1("mbo");
      }});
  const auto plain = analyze(tree);
  if (plain.fillable()) fail("depth tree over an ob with no as-of read should be unfillable");
  bool namesOb = false;
  for (const auto& r : plain.refusals) {
    if (r.culprit == "atomic provider 'ob'") namesOb = true;
    if (r.culprit.find("BookDepth") != std::string::npos)
      fail("the BookDepth node itself must not be refused:" + describe(plain));
  }
  if (!namesOb) fail("the refusal should name the ob provider:" + describe(plain));

  // Build: a declared tick the data's tick disagrees with is refused; the
  // matching one builds. No data tick yet: builds (checked per sample).
  auto build = [&store, &dispatcher](const std::string& json) {
    tree::Deps deps;
    deps.store = &store;
    deps.dispatcher = &dispatcher;
    auto responder = std::make_shared<nodes::Responder>(
        [](const server::RequestKey&, const StreamValue&) {}, server::RequestKey{1});
    rapidjson::Document d;
    d.Parse(json.c_str());
    auto built = tree::buildForRequest(d, deps, responder);
    for (auto& n : built.keepAlive) if (n) n->shutdown();
    if (built.head) built.head->shutdown();
  };
  try { build(depthRequest("TICK", R"(,"tick":0.05)")); }
  catch (const std::exception& ex) { fail(std::string("no data tick should build: ") + ex.what()); }
  connector.orderBooks()->setTickSize("TICK", 0.01);
  try {
    build(depthRequest("TICK", R"(,"tick":0.05)"));
    fail("a declared tick of 0.05 against the data's 0.01 built");
  } catch (const std::runtime_error& ex) {
    if (std::string(ex.what()).find("disagrees") == std::string::npos)
      fail(std::string("wrong refusal: ") + ex.what());
  }
  try { build(depthRequest("TICK", R"(,"tick":0.01)")); }
  catch (const std::exception& ex) { fail(std::string("matching tick should build: ") + ex.what()); }

  pool.shutdown();
  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

// ACCEPTANCE (fillable through the as-of lookup): judged by krn's fill walk.
TEST(BookDepthFillDeathTest, FillableExactlyWhenTheObProviderIsAndTheTickIsChecked) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(runFillAndTick(), ::testing::ExitedWithCode(0), "");
}

// ---------------------------------------------------------------------------
// ENC-1909: the read is exact whatever the delivery timing
// ---------------------------------------------------------------------------
//
// The live path on the plugin's real book (a fresh MarketConnector: its
// OrderBookManager with as-of history, its `ob` provider), a real Dispatcher
// and a real ThreadPool, so a bucket is bound on this (the ingress) thread and
// read on a pool worker. A book change stamped INSIDE bucket 0 arrives after
// the trade that closes bucket 0, i.e. between the close and the delivery.
// The worker is held so the change lands either before or after the read,
// and the run is repeated free. Every run emits the same records in the same
// order, and their merged view equals the event-time-ordered fill.

namespace {

struct Step {
  enum Kind { Clear, Add, Trade } kind;
  std::int64_t  ms;
  Side          side = Side::Bid;
  double        px = 0.0;
  std::uint64_t size = 0;
  std::uint64_t id = 0;
  bool          closesBucket0 = false;   // the trade that hands bucket 0 out
  bool          late = false;            // arrives after that trade
};

// Arrival order. Bucket 0 is [0, 60 s): its last trade is at 50 s, so it is
// read as of 50 s. The add at 40 s (bid 100.00 +7) is late: it arrives after
// the 61 s trade that closes bucket 0. The 70 s trade carries what it moved.
std::vector<Step> lateBookScenario() {
  return {
    {Step::Clear, 0},
    {Step::Add, 1'000, Side::Bid, 100.00, 10, 1},
    {Step::Add, 1'000, Side::Ask, 100.02, 20, 2},
    {Step::Trade, 2'000, Side::Bid, 100.01, 1},
    {Step::Add, 10'000, Side::Bid, 99.99, 5, 3},
    {Step::Trade, 50'000, Side::Bid, 100.01, 2},
    {Step::Trade, 61'000, Side::Bid, 100.01, 3, 0, /*closesBucket0=*/true},
    {Step::Add, 40'000, Side::Bid, 100.00, 7, 4, false, /*late=*/true},
    {Step::Add, 62'000, Side::Ask, 100.03, 9, 5},
    {Step::Trade, 70'000, Side::Bid, 100.02, 4},
    {Step::Trade, 125'000, Side::Bid, 100.02, 5},
    {Step::Trade, 130'000, Side::Bid, 100.02, 6},
  };
}

// The same input in event-time order (stable): what a fill replays.
std::vector<Step> eventTimeOrder(std::vector<Step> s) {
  std::stable_sort(s.begin(), s.end(), [](const Step& a, const Step& b) { return a.ms < b.ms; });
  return s;
}

// A record as the consumer receives it, the symbol left out (each run has
// its own), the Responder's watermark in.
std::string recordOf(const StreamValue& sv) {
  std::ostringstream o;
  o.precision(17);
  o << sv.bucketStartMs << '|' << sv.eventTimeNs << '|' << sv.watermarkNs << '|' << sv.warm;
  for (const auto& k : sv.keys)
    o << '|' << k.name << '='
      << (k.value.arm == OutputKeyScalar::Arm::Float64 ? k.value.f64
                                                       : static_cast<double>(k.value.i64));
  o << "|bid=" << field(sv, "bidSize") << "|ask=" << field(sv, "askSize");
  return o.str();
}

struct Emitted {
  std::vector<std::string> records;   // in emission order
  Cells merged;                       // per (time, price), the newest view
};

// When the worker is released relative to the late change.
enum class Gate { None, ReadBeforeLate, ReadAfterLate };

// Feeds `steps` for `sym` through a fresh Dispatcher: on `pool` (live) or
// inline (pool null: the fill's shape). With a gate, `pool` has one worker,
// held from just before the closing trade until before or after the late
// change.
Emitted runPinned(market::MarketConnector& conn, const std::string& sym,
                  const std::vector<Step>& steps, rt::ThreadPool* pool, Gate gate) {
  OrderBookManager& books = *conn.orderBooks();
  books.setTickSize(sym, 0.01);
  AtomicStore store;
  Dispatcher disp(pool, &store);
  tree::Deps deps;
  deps.store = &store;
  deps.dispatcher = &disp;
  deps.pool = pool;
  std::mutex mx;
  Emitted out;
  std::size_t keyless = 0;
  auto responder = std::make_shared<nodes::Responder>(
      [&](const server::RequestKey&, const StreamValue& sv) {
        std::lock_guard<std::mutex> lk(mx);
        auto p = keyOf(sv, "price");
        if (!p || sv.keys.size() != 2) { ++keyless; return; }
        out.records.push_back(recordOf(sv));
        const auto cell = std::make_pair(sv.bucketStartMs, *p);
        auto it = out.merged.find(cell);
        if (it == out.merged.end() || sv.watermarkNs > it->second.first)
          out.merged[cell] = {sv.watermarkNs, out.records.back()};
      },
      server::RequestKey{1});
  auto d = parse(depthRequest(sym, R"(,"tick":0.01,"levels":3)"));
  auto built = tree::buildForRequest(d, deps, responder);

  std::promise<void> release;
  std::shared_future<void> released = release.get_future().share();
  bool held = false;
  auto unhold = [&] {
    if (!held) return;
    release.set_value();
    held = false;
    pool->drain();
  };
  for (const Step& s : steps) {
    const std::int64_t ns = (kT0Ms + s.ms) * kMsNs;
    if (s.late && gate == Gate::ReadBeforeLate) unhold();
    switch (s.kind) {
      case Step::Clear:
        books.onClear(sym, 1, static_cast<std::uint64_t>(ns));
        break;
      case Step::Add:
        if (!books.onAdd(sym, s.id, s.side, s.px, s.size, 0)) fail("add refused");
        books.noteChangeTime(sym, static_cast<std::uint64_t>(ns));
        break;
      case Step::Trade: {
        if (s.closesBucket0 && gate != Gate::None) {
          pool->post([released] { released.wait(); });
          held = true;
        }
        auto payload = std::make_shared<rapidjson::Document>();
        payload->SetObject();
        auto& a = payload->GetAllocator();
        payload->AddMember("price", rapidjson::Value(s.px), a);
        payload->AddMember("volume", rapidjson::Value(static_cast<double>(s.size)), a);
        Event ev;
        ev.type = "tick";
        ev.symbol = sym;
        ev.payload = payload;
        ev.eventTimeNs = ns;
        disp.onTick(ev);
        break;
      }
    }
    if (s.late && gate == Gate::ReadAfterLate) unhold();
  }
  unhold();
  if (pool) pool->drain();
  for (auto& n : built.keepAlive) if (n) n->shutdown();
  if (built.head) built.head->shutdown();
  if (pool) pool->drain();
  if (keyless) fail(sym + ": " + std::to_string(keyless) + " values without (time, price)");
  return out;
}

// The merged view with zero cells dropped (a zero cell is an empty one).
std::map<std::pair<std::int64_t, double>, std::string> viewOf(const Cells& c) {
  std::map<std::pair<std::int64_t, double>, std::string> v;
  for (const auto& [cell, rec] : c) {
    if (rec.second.find("|bid=0|ask=0") != std::string::npos) continue;
    // The content only: the watermark is a function of the delivery order,
    // which a fill (no stragglers to re-send) does not share.
    const auto& r = rec.second;
    const auto p1 = r.find('|');
    const auto p2 = r.find('|', p1 + 1);
    const auto p3 = r.find('|', p2 + 1);
    v[cell] = r.substr(0, p2) + r.substr(p3);
  }
  return v;
}

std::string join(const std::vector<std::string>& v) {
  std::string s;
  for (const auto& r : v) s += "\n    " + r;
  return s;
}

[[noreturn]] void runLateBookEventIsExact() {
  util::Config cfg;
  AtomicStore regStore;
  rt::ThreadPool regPool(1);
  Dispatcher regDisp(&regPool, &regStore);
  boost::asio::io_context ioc;
  rt::ShutdownCoordinator shutdown;
  engine::EngineRegistries regs{
    &cfg, &regPool, &regStore, &regDisp, &shutdown, &ioc,
    &engine::EventTypeRegistry::singleton(),
    &engine::EventComputerRegistry::singleton(),
    &engine::NodeTypeRegistry::singleton(),
    &engine::IngressRegistry::singleton(),
    &engine::ConfigNamespaceRegistry::singleton(),
    &AtomicProviderRegistry::singleton(),
    &FunctionMap::instance(),
    &util::logger(),
    &engine::ProtocolIngressRegistry::singleton(),
  };
  engine::EventComputerRegistry::clear();
  registerBuiltinNodeTypes();
  market::MarketConfig marketCfg;
  market::MarketConnector conn(marketCfg);
  conn.registerWith(regs);
  if (!AtomicProviderRegistry::hasAsOf("ob")) fail("the plugin's ob has no as-of read");

  const auto arrival = lateBookScenario();
  int run = 0;
  auto sym = [&run] { return "LATE" + std::to_string(run++); };

  // The event-time fill: inline, in event-time order.
  const Emitted fill = runPinned(conn, sym(), eventTimeOrder(arrival), nullptr, Gate::None);

  // Live, the worker held across the late change: the read runs before it,
  // then after it. Then free, on four workers, repeatedly.
  std::vector<std::pair<std::string, Emitted>> lives;
  {
    rt::ThreadPool p(1);
    lives.emplace_back("read before the late change",
                       runPinned(conn, sym(), arrival, &p, Gate::ReadBeforeLate));
    p.shutdown();
  }
  {
    rt::ThreadPool p(1);
    lives.emplace_back("read after the late change",
                       runPinned(conn, sym(), arrival, &p, Gate::ReadAfterLate));
    p.shutdown();
  }
  for (int i = 0; i < 20; ++i) {
    rt::ThreadPool p(4);
    lives.emplace_back("free run " + std::to_string(i),
                       runPinned(conn, sym(), arrival, &p, Gate::None));
    p.shutdown();
  }

  // 1. The same records, in the same order, in every run.
  const auto& ref = lives.front().second.records;
  if (ref.empty()) fail("the live run emitted nothing");
  for (const auto& [name, e] : lives)
    if (e.records != ref)
      fail(name + " emitted different records:" + join(e.records) +
           "\n  than " + lives.front().first + ":" + join(ref));

  // 2. The merged view equals the event-time fill.
  const auto fillView = viewOf(fill.merged);
  if (fillView.empty()) fail("the fill emitted nothing");
  for (const auto& [name, e] : lives) {
    const auto liveView = viewOf(e.merged);
    if (liveView != fillView) {
      std::vector<std::string> l, f;
      for (const auto& [c, r] : liveView) l.push_back(r);
      for (const auto& [c, r] : fillView) f.push_back(r);
      fail(name + ": merged view differs from the fill\n  live:" + join(l) + "\n  fill:" + join(f));
    }
  }

  // 3. The scenario bites: bucket 0's best bid (100.00) is first delivered
  // without the late +7 (read as known at its bind), then re-sent with it, and
  // the fill holds it.
  const std::int64_t b0 = kT0Ms / 60'000 * 60'000;
  std::vector<std::string> bid100;
  for (const auto& r : ref)
    if (r.rfind(std::to_string(b0) + "|", 0) == 0 && r.find("|price=100|") != std::string::npos)
      bid100.push_back(r);
  if (bid100.size() != 2 || bid100[0].find("|bid=10|") == std::string::npos ||
      bid100[1].find("|bid=17|") == std::string::npos)
    fail("bucket 0's 100.00 level should be sent as 10, then re-sent as 17:" + join(bid100));
  bool fillHas17 = false;
  for (const auto& [cell, r] : fillView)
    if (cell.first == b0 && r.find("|price=100|") != std::string::npos &&
        r.find("|bid=17|") != std::string::npos)
      fillHas17 = true;
  if (!fillHas17) fail("the fill's bucket 0 lacks the late +7 at 100.00");

  regPool.shutdown();
  std::fflush(stderr);
  std::_Exit(bad == 0 ? 0 : 1);
}

} // namespace

// ACCEPTANCE (ENC-1909): with a real thread pool and a late book change
// between a bucket's close and its delivery, every run emits the same
// records, and their merged view equals the event-time fill.
TEST(BookDepthExactReadDeathTest, ALateBookChangeGivesTheSameRecordsWhateverTheTiming) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(runLateBookEventIsExact(), ::testing::ExitedWithCode(0), "");
}
