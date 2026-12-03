#include "krn/market/MarketConnector.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include <atomic>
#include <chrono>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/market/BookDepth.hpp"
#include "krn/market/BookProvider.hpp"
#include "krn/atomic/AtomicProviderRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/engine/ConfigNamespaceRegistry.hpp"
#include "krn/engine/EngineRegistries.hpp"
#include "krn/engine/EventComputerRegistry.hpp"
#include "krn/engine/FillDeclaration.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/engine/IngressRegistry.hpp"
#include "krn/engine/ProtocolIngressRegistry.hpp"
#include "krn/market/MarketIngress.hpp"
#include "krn/feed/IFeedAdapter.hpp"
#include "krn/feed/IFlowObserver.hpp"
#include "krn/feed/ItchAdapter.hpp"
#include "krn/flow/FlowComponent.hpp"
#include "krn/ob/FunctionalSnapshotSource.hpp"
#include "krn/ob/ObMaterializer.hpp"
#include "krn/ob/ObProvider.hpp"
#include "krn/market/FeedServer.hpp"
#include "krn/util/Config.hpp"
#include "krn/util/Logger.hpp"
#include "krn/market/WsFeedClient.hpp"

namespace krn::market {

namespace {

// Parse a comma-separated list into a vector<string>, trimming whitespace and
// dropping empty tokens.
std::vector<std::string> splitCSV(std::string_view value) {
  std::vector<std::string> out;
  std::string s(value);
  std::istringstream ss(s);
  std::string tok;
  while (std::getline(ss, tok, ',')) {
    auto b = tok.find_first_not_of(" \t");
    auto e = tok.find_last_not_of(" \t");
    if (b == std::string::npos) continue;
    out.emplace_back(tok.substr(b, e - b + 1));
  }
  return out;
}

// Apply a single key=value observation to a MarketFieldMap, where `tail` is
// the part of the config key after the namespace prefix (e.g. "priceFields"
// or "name"). Returns true if the key was recognized.
bool applyMarketSourceKey(MarketFieldMap& fm,
                          std::string_view tail,
                          std::string_view value) {
  if (tail == "name")              { fm.name = std::string(value); return true; }
  if (tail == "priceFields")       { fm.priceFields  = splitCSV(value);
                                     if (fm.priceFields.empty())
                                       fm.priceFields = {"lastPrice", "price", "last", "px"};
                                     return true; }
  if (tail == "volumeFields")      { fm.volumeFields = splitCSV(value);
                                     if (fm.volumeFields.empty())
                                       fm.volumeFields = {"volume", "vol", "qty", "size"};
                                     return true; }
  if (tail == "bidFields")         { fm.bidFields    = splitCSV(value); return true; }
  if (tail == "askFields")         { fm.askFields    = splitCSV(value); return true; }
  if (tail == "timestampField")    { fm.timestampField = std::string(value); return true; }
  if (tail == "taEnabled")         { fm.taEnabled = (value == "true" || value == "1" || value == "yes");
                                     return true; }
  return false;
}

// Review F5: ConfigNamespaceRegistry is process-global and first-wins, so a
// reader capturing one connector's FlowConfigSource would keep receiving
// every later connector's `flow.*` keys. The namespace is registered with one
// forwarding reader per process, aimed at whichever connector registered
// most recently (keys are dispatched right after that registerWith, D7).
struct FlowConfigSlot {
  std::mutex                              mu;
  std::shared_ptr<flow::FlowConfigSource> current;
};
FlowConfigSlot& flowConfigSlot() {
  static FlowConfigSlot s;
  return s;
}
std::atomic<bool> gFlowNamespaceOurs{false};

// ENC-1907: the book manager BookDepth nodes check their tick against.
struct BookDepthSlot {
  std::mutex                        mu;
  std::shared_ptr<OrderBookManager> books;
};
BookDepthSlot& bookDepthSlot() {
  static BookDepthSlot s;
  return s;
}

void registerFlowNamespace(engine::ConfigNamespaceRegistry& ns,
                           std::shared_ptr<flow::FlowConfigSource> src) {
  {
    std::lock_guard<std::mutex> lk(flowConfigSlot().mu);
    flowConfigSlot().current = std::move(src);
  }
  const bool registered = ns.registerNamespace("flow",
    [](std::string_view tail, std::string_view value) -> bool {
      std::shared_ptr<flow::FlowConfigSource> cur;
      {
        std::lock_guard<std::mutex> lk(flowConfigSlot().mu);
        cur = flowConfigSlot().current;
      }
      return cur && cur->apply(tail, value);
    });
  if (registered) {
    gFlowNamespaceOurs.store(true, std::memory_order_release);
  } else if (!gFlowNamespaceOurs.load(std::memory_order_acquire)) {
    // Someone else owns `flow`: our keys would never arrive. Say so loudly
    // rather than run with defaults silently.
    util::logger().log(util::LogLevel::Error, "flow.config.namespace_taken",
                       {{"prefix", "flow"}});
  }
}

} // namespace

MarketConnector::MarketConnector()
  : _flowObservers(std::make_shared<feed::FlowObserverRegistry>()) {}
MarketConnector::MarketConnector(MarketConfig marketCfg)
  : _marketCfg(std::move(marketCfg)),
    _flowObservers(std::make_shared<feed::FlowObserverRegistry>()) {}
MarketConnector::~MarketConnector() = default;

void MarketConnector::registerWith(engine::EngineRegistries& reg) {
  if (!reg.cfg || !reg.io || !reg.dispatcher || !reg.computers || !reg.configNs ||
      !reg.protocols) {
    throw std::runtime_error("MarketConnector: incomplete EngineRegistries");
  }

  // ---- MarketFieldMap (populated by the configNs reader during dispatchPendingKeys) ----
  _fieldMap = std::make_shared<MarketFieldMap>();

  // Canonical namespace: keys live under "market.source.*". The reader
  // receives the tail (everything after "market.") and routes the
  // "source.<x>" subset into the field map.
  auto fieldMap = _fieldMap;
  reg.configNs->registerNamespace("market",
    [fieldMap](std::string_view tail, std::string_view value) -> bool {
      if (tail.rfind("source.", 0) != 0) return false;
      return applyMarketSourceKey(*fieldMap, tail.substr(7), value);
    });

  // Legacy "source.*" namespace: one-release deprecation alias. Logged once
  // per process; the warning surfaces in tests via Logger.
  static std::atomic<bool> deprecationWarned{false};
  reg.configNs->registerNamespace("source",
    [fieldMap](std::string_view tail, std::string_view value) -> bool {
      bool expected = false;
      if (deprecationWarned.compare_exchange_strong(expected, true)) {
        util::logger().log(util::LogLevel::Warn,
          "config.deprecated_prefix",
          {{"prefix", "source"}, {"replacement", "market.source"},
           {"window", "one release"}});
      }
      return applyMarketSourceKey(*fieldMap, tail, value);
    });

  // ---- Order book engine ----
  _obManager = std::make_shared<OrderBookManager>();
  if (_marketCfg.allowNegativePrices) {
    _obManager->setAllowNegativePrices(true);
  }

  auto obManager = _obManager;

  // The `ob.*` reader (BookProvider.hpp). A book_events replay reads as no
  // data until its symbol's first Clear (ENC-1757).
  const BookProvider book = makeBookProvider(_obManager);
  _snapSource = book.source;
  _obProvider = book.provider;

  // Fill declaration (ENC-1769, ENC-1757; chart-fill SPEC §2.4 item 1, D-u,
  // D-p).
  //
  // THE REBUILD (ENC-1757). The plugin rebuilds its book from raw MBO only,
  // L1 source `mbo` (`book_events`), never a snapshot: a Clear row empties
  // the book and it keeps applying (RecordAdapter, OrderBookManager::onClear),
  // and the book reads as no data until the replay has passed a Clear. The
  // vendor's opening block (the F_SNAPSHOT Clear + resting Adds ingest moves to
  // `book_snapshots`) is NOT an input: measured on NVDA it always equals the
  // book carried over from the day before, so it adds nothing a longer warm-up
  // does not. The warm-up is therefore "back to a plain Clear", declared as a
  // span of event time (MarketConfig `book.warmupHours`, default 10 days: the
  // NVDA files open every Monday with a plain Clear, 7 days 1 hour apart at
  // most across the DST change; 8 days 1 hour when a Monday holiday moves it
  // to Tuesday). A replay that finds no Clear inside it reads
  // as no data, never a partial book.
  //
  // REPLAYABLE, AS OF EVENT TIME (ENC-1894; chart-fill SPEC M6, krn ENC-1844,
  // ENC-1892). The provider registers an as-of lookup (BookProvider::getAsOf):
  // a bar reads the book as of its own last event time, built from the
  // changes at times <= it only, live and replayed alike, never the newer
  // book. The book keeps that history back `book.asOfHistoryMinutes` of event
  // time behind its newest change (the plugin's own declaration); a read
  // older than it throws, and the read is empty. The book is a function of
  // the MBO replayed alone, from its first Clear (ENC-1757).
  //
  // Known limit (krn AtomicProviderRegistry): a late book change re-fires no
  // bar by itself. An MBO feed is sequenced, so its changes arrive in event
  // time order and a past bar's book does not change after it is read.
  _obManager->setAsOfHistory(static_cast<std::int64_t>(_marketCfg.bookAsOfHistoryMinutes) *
                             60'000'000'000LL);
  auto bookReader = book;
  const std::int64_t warmupSpanNs =
      static_cast<std::int64_t>(_marketCfg.bookWarmupHours) * 3'600'000'000'000LL;
  AtomicProviderRegistry::registerNamespace("ob",
    [bookReader](const std::string& symbol, const std::string& fullKey) -> double {
      return bookReader.get(symbol, fullKey);
    },
    [bookReader](const std::string& symbol, const std::string& fullKey,
                 std::int64_t asOfEventTimeNs) -> double {
      return bookReader.getAsOf(symbol, fullKey, asOfEventTimeNs);
    },
    engine::ComponentFillFn{[warmupSpanNs](const util::Config&) {
      auto f = engine::FillDeclaration::replayableWith(
          engine::HistoryDepth{warmupSpanNs, 0}).readingL1("mbo");
      return f;
    }});
  // ob.* is never pushed, so a Listener on it is refused (ENC-1575).
  AtomicProviderRegistry::markPipelineOnly("ob");

  // ---- Book depth keyed by (time, price) (ENC-1907, BookDepth.hpp) ----
  // Reads the book through the `ob` provider registered above. The node type
  // is first-wins and process-wide, like the provider namespace is latest-
  // wins: a node checks its declared tick against the book manager of the
  // connector that registered most recently, the one behind `ob`.
  {
    std::lock_guard<std::mutex> lk(bookDepthSlot().mu);
    bookDepthSlot().books = _obManager;
  }
  registerBookDepthNode([]() -> std::shared_ptr<const OrderBookManager> {
    std::lock_guard<std::mutex> lk(bookDepthSlot().mu);
    return bookDepthSlot().books;
  });

  // ---- Order-flow component (ENC-1646, order-flow SPEC D1, D3, D7) ----
  // An IFlowObserver on every market ingress source's IngressApplier. Its
  // `flow.*` config arrives during dispatchPendingKeys (after this), so the
  // reader only records values; start() snapshots them.
  if (_flow) _flowObservers->remove(_flow.get());   // a second registerWith replaces it
  _flow = std::make_shared<flow::FlowComponent>(
      flow::FlowComponent::Env{reg.dispatcher, reg.store, _obManager.get(), reg.io});
  _flowObservers->add(_flow);
  registerFlowNamespace(*reg.configNs, _flow->configSource());

  // Fill declaration (ENC-1769, ENC-1865; chart-fill SPEC §2.4 item 1, D-u):
  // every `flow.*` key is NOT replayable. The flow component is no provider,
  // computer or node type. It writes straight into the engine
  // (FlowPublisher: notifyListeners and AtomicStore::set) from the order
  // book's changes. The replayed book is rebuilt from raw MBO (ENC-1757), but
  // only from its first Clear, and flow's operators run on every change before
  // it too; nothing here makes flow's writes timed or gated. So a tree that
  // reads any `flow.*` key is refused, never approximated. Marked here, not in
  // start(), and whether or not flow is enabled: the fill process calls only
  // registerWith.
  AtomicProviderRegistry::markNotReplayable("flow",
      "order-flow values are computed from the order book's changes, and a "
      "replayed book is exact only from its first Clear while flow runs on every "
      "change before it (ENC-1757, chart-fill SPEC D-u)");

  // Register the two market ingress factories. Engine driver instantiates
  // each entry of cfg.ingress[] whose kind matches; factories close over
  // the connector-owned OrderBookManager so feed handlers can write into
  // it directly. Per-entry params (port, url, adapter, symbols) come from
  // the parsed ingress.N.* sub-keys.
  auto flowObservers = _flowObservers;
  reg.ingress->registerIngress("market.feedserver",
    [obManager, flowObservers](engine::EngineRegistries& r,
                const engine::IngressParams& params) -> std::unique_ptr<engine::IIngressSource> {
      unsigned short port = 9001;
      auto pit = params.find("port");
      if (pit != params.end()) {
        try { port = static_cast<unsigned short>(std::stoi(pit->second)); }
        catch (...) {}
      }
      auto fs = std::make_unique<FeedServer>(*r.io, r.dispatcher, obManager.get(), port,
                                             flowObservers);
      return std::make_unique<FeedServerIngress>(std::move(fs));
    });

  const std::string itchSessionTz = _marketCfg.itchSessionTz;
  reg.ingress->registerIngress("market.wsclient",
    [obManager, flowObservers, itchSessionTz](engine::EngineRegistries& r,
                const engine::IngressParams& params) -> std::unique_ptr<engine::IIngressSource> {
      std::string url;
      std::string adapter = "itch";
      auto uit = params.find("url");      if (uit != params.end()) url = uit->second;
      auto ait = params.find("adapter");  if (ait != params.end()) adapter = ait->second;
      std::vector<std::string> symbols;
      auto sit = params.find("symbols");
      if (sit != params.end()) {
        std::stringstream ss(sit->second);
        std::string tok;
        while (std::getline(ss, tok, ',')) {
          auto b = tok.find_first_not_of(" \t");
          auto e = tok.find_last_not_of(" \t");
          if (b != std::string::npos) symbols.emplace_back(tok.substr(b, e - b + 1));
        }
      }
      if (symbols.empty()) symbols = {"*"};

      std::unique_ptr<feed::IFeedAdapter> ad;
      // itch.sessionTz was validated by MarketConfig; every adapter kind
      // today is ITCH.
      feed::ItchAdapter::Options itchOpts;
      itchOpts.sessionTz = itchSessionTz;
      ad = std::make_unique<feed::ItchAdapter>(std::move(itchOpts));
      (void)adapter;

      auto client = std::make_shared<ws::WsFeedClient>(
          *r.io, r.dispatcher, obManager.get(),
          url, std::move(ad), symbols, flowObservers);
      return std::make_unique<WsFeedClientIngress>(std::move(client));
    });

  // forum connector rows with protocol "itch" become market.wsclient ingress
  // entries (ENC-1574).
  reg.protocols->registerProtocol("itch", "market.wsclient");

  // Register the "tick" computer factory through the engine registry. Each
  // Dispatcher's onTick lazily instantiates one MarketTickComputer per type
  // using the dispatcher's own cfg + this connector's configured field map.
  // The factory captures _fieldMap by shared_ptr so updates from the
  // configNs reader (which run during dispatchPendingKeys, AFTER
  // registerWith) reach future computer instances.
  auto fieldMapShared = _fieldMap;
  auto marketCfg = _marketCfg;
  //
  // Fill declaration (ENC-1769; chart-fill SPEC §2.4 item 1, D-p): replayable.
  // Its TA output is a function of the symbol's own trade prices and volumes,
  // in order, with no clock. Depth: `taHistoryMax` records of the stream. The
  // computer keeps the last taHistoryMax ticks and runs the TA suite over all
  // of them (the EMA is seeded from the oldest one held, MarketTA.cpp), so its
  // output matches live only once that many records have been replayed.
  //
  // Known limit, not refused (ENC-1769 ruling): the computer admits at most
  // `maxSymbols` symbols (default 10000) and drops any symbol first seen after
  // that, so in live which symbols get TA depends on cross-symbol arrival
  // order. A one-symbol fill always admits its symbol, so past that cap a fill
  // can show TA values live never computed.
  //
  // The `bid`, `ask` and `spread` it also writes come from the order book on
  // the ITCH path (IngressApplier::injectTopOfBook, ENC-1817). They are marked
  // not replayable below, so the computer's declaration covers its TA output.
  //
  // As-of writes (ENC-1886, krn ENC-1843): declared. Every store write goes
  // through ComputeContext::setAt / setVersions, timed at the tick's event
  // time, and a late tick rewrites every later version it changed (the
  // MarketTickComputer comment, MarketTA.hpp). Without the declaration krn
  // refuses every live tree whose clock re-reads bars, and every fill.
  reg.computers->registerFactory("tick", "market.tick",
    engine::EventComputerRegistry::Factory{
      [fieldMapShared, marketCfg](const util::Config& dispatcherCfg) {
        return std::make_unique<MarketTickComputer>(dispatcherCfg, *fieldMapShared, marketCfg);
      }},
    engine::ComponentFillFn{[marketCfg](const util::Config& c) {
      const int H = std::max(1, c.taHistoryMax);
      engine::HistoryDepth d;
      d.count = static_cast<std::uint64_t>(H);
      // L1 source: trades (ENC-1865, D-i): trade ticks from the trades table
      // or derived from MBO executions (ENC-1768).
      // Late reads (ENC-1921, krn ENC-1920): implemented, NOT declared. The
      // computer answers a reader of a TA output that appears mid-stream
      // (MarketTickComputer::onLateRead), live and in a replay alike. But a
      // split child built by the computer's OWN push (a split headed on a TA
      // key) is answered by krn only after that push, after the child's first
      // read, so its output still depends on co-tenancy (krn ENC-1931;
      // LIMITATIONS.md KC-L-1921). Until krn fixes that, `answersLateReads`
      // stays undeclared and krn refuses every fill whose lazily built node
      // reads one of the listed outputs: refused, never approximated.
      auto f = engine::FillDeclaration::replayableWith(d).readingL1("trades").writingAsOf();
      // Per output field (ENC-1905, krn ENC-1904; chart-fill SPEC D-p): every
      // key the computer writes or notifies, each with the earlier trades
      // after which it equals live (market::tickOutputWarmups). So a tree
      // reading only the trade price (lastPrice, a pass-through) waits for no
      // TA warm-up and fills from the first trade. With the list declared, `d`
      // above is no longer used; it stays as the whole-window bound.
      for (auto& [key, count] : market::tickOutputWarmups(marketCfg, static_cast<std::size_t>(H))) {
        engine::HistoryDepth od;
        od.count = count;
        f = f.withOutput(key, od);
      }
      return f;
    }});

  // Fill declaration (ENC-1769 ruling; chart-fill SPEC §2.4 item 1, D-u):
  // `bid`, `ask` and `spread` are NOT replayable. IngressApplier puts the
  // reconstructed book's best bid/ask on every tick that lacks them (ENC-1817),
  // and the tick computer stores bid, ask and their spread, so all three come
  // from the book. A replayed book is exact only from its first Clear
  // (ENC-1757), and the injection does not wait for it. A tree reading
  // any of them, as a raw tick field or a stored value, is refused, never
  // approximated. This also refuses a future source whose ticks carry the
  // venue's own bid/ask; none exists today.
  for (const char* key : {"bid", "ask", "spread"})
    AtomicProviderRegistry::markNotReplayable(key,
        "on the ITCH path it is the order book's top of book "
        "(IngressApplier::injectTopOfBook), and a replayed book is exact only "
        "from its first Clear, which the injection does not wait for (ENC-1757, "
        "chart-fill SPEC D-u)");

  // ENC-31: FeedServer + WsFeedClient construction is no longer the
  // connector's job. The engine driver (main.cpp) instantiates them via
  // the registered ingress factories above using cfg.ingress[] entries
  // (which include the legacy synthesis path for feedPort/feedUrl/
  // feeds.N.*). Connector just registers the factories and ob.* atomic
  // provider; nothing else to do here.
}

void MarketConnector::start() {
  // ENC-31: ingress sources are engine-driven now. The connector has no
  // long-lived process to start beyond the ob.* AtomicProviderRegistry
  // entry that registerWith already published — and the flow component's
  // config snapshot (ENC-1646, D7: values arrive after registerWith).
  if (_flow) {
    _flow->start();
    if (!_flow->enabled()) {
      _flowObservers->remove(_flow.get());   // no TobChange is computed with no observer
      util::logger().log(util::LogLevel::Info, "flow.disabled");
    }
  }
}

void MarketConnector::stop() noexcept {
  // Clear the ob.* AtomicProvider namespace so subsequent listener
  // resolutions return nullopt. Order: connectors-stop (priority 30)
  // runs first, then ingress-stop (35) tears down FeedServer +
  // WsFeedClient — same temporal sequence as the pre-ENC-31 per-step
  // priorities (ob-provider-clear=50, feed-stop=55, feed-ws-stop=56).
  try { AtomicProviderRegistry::clear(); } catch (...) {}
  if (_flow && _flowObservers) _flowObservers->remove(_flow.get());
}

} // namespace krn::market
