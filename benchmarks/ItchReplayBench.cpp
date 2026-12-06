// bench_itch_replay (ENC-1888): the per-tick cost of the live ITCH path, timed
// over a recorded feed replay.
//
// The path is the one WsFeedClient::handleMessage runs for every frame, below
// the socket: ItchAdapter::translate -> IngressApplier::apply ->
// OrderBookManager + Dispatcher::onTick -> MarketTickComputer -> AtomicStore.
// The store, pool and dispatcher are set up as krn's Host does (setCaps,
// threadPoolSize), and the computer is the one the market.tick factory builds:
// MarketTickComputer(cfg, the default MarketFieldMap, MarketConfig), with both
// configs read from the same INI the server takes.
//
// Each run builds a fresh engine and replays the whole capture once, in wire
// order, so every run does identical work and the replay never feeds a tick
// older than one already seen. Only the replay is timed; setup and teardown
// are not. ticks/s is TickEvents dispatched divided by the replay's wall time,
// so it charges each tick its share of the book work between ticks, as the
// live path does.
//
// The capture is read once before any run, so no file I/O is timed.
//
// Usage: bench_itch_replay <capture.ndjson> <krn.conf> [runs=30] [warmup=3] [reads=none|all]
// Prints one line per timed run, a summary, and a fingerprint of the final
// store (a few keys per symbol) so two builds can be shown to have computed
// the same thing.

#include "krn/AtomicStore.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/FunctionRegistry.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IngressApplier.hpp"
#include "krn/feed/ItchAdapter.hpp"
#include "krn/market/MarketConfig.hpp"
#include "krn/market/MarketFieldMap.hpp"
#include "krn/market/MarketTA.hpp"
#include "krn/rt/ThreadPool.hpp"
#include "krn/util/Config.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <set>
#include <string>
#include <variant>
#include <vector>

using namespace krn;

namespace {

struct RunResult {
  std::uint64_t frames = 0;
  std::uint64_t ticks = 0;
  double        seconds = 0.0;
  double        fingerprint = 0.0;
  std::size_t   symbols = 0;
  std::size_t   keysPresent = 0;
};

// Keys read back after a run. Values only: equal fingerprints across builds
// mean the replay drove the same computation to the same final state.
constexpr const char* kFingerprintKeys[] = {
    "lastPrice", "volume", "vwap", "sma_50", "ema_21", "rsi_14", "atr_14", "obv"};

// ENC-1893: with `reads` = "all", a pull read of every key the tick computer
// writes is declared for every symbol in the capture before the replay, as a
// server whose subscriptions read every output. Since ENC-1896 the computer
// computes only what is read, so without it the replay computes no TA at all;
// with it, the computer does the work the pre-ENC-1896 builds always did (the
// fingerprint matches theirs).
RunResult runOnce(const std::vector<std::string>& lines, const std::string& confPath,
                  const std::set<std::string>& readSymbols) {
  util::Config cfg;
  if (!cfg.loadFromFile(confPath)) {
    std::fprintf(stderr, "cannot load %s\n", confPath.c_str());
    std::exit(2);
  }
  market::MarketConfig marketCfg;
  marketCfg.loadFromFile(confPath);

  registerBuiltinFunctions();
  const unsigned poolSize = cfg.threadPoolSize > 0
      ? static_cast<unsigned>(cfg.threadPoolSize) : 4u;
  rt::ThreadPool pool(poolSize);
  AtomicStore store;
  store.setCaps(static_cast<std::size_t>(std::max(0, cfg.maxSymbols)),
                static_cast<std::size_t>(std::max(0, cfg.maxFieldsPerSymbol)));
  if (!readSymbols.empty()) {
    const auto keys = market::tickOutputWarmups(
        marketCfg, static_cast<std::size_t>(std::max(1, cfg.taHistoryMax)));
    for (const auto& sym : readSymbols)
      for (const auto& kv : keys) store.declareRead(sym, kv.first);
  }
  OrderBookManager obm;
  Dispatcher dispatcher(&pool, &store, cfg);
  dispatcher.addComputer(std::make_unique<MarketTickComputer>(
      cfg, market::MarketFieldMap{}, marketCfg));
  feed::ItchAdapter adapter;   // default options: sessionTz UTC, as krn.conf
  feed::IngressApplier applier(&dispatcher, &obm);

  std::set<std::string> symbols;
  RunResult r;
  const auto t0 = std::chrono::steady_clock::now();
  for (const auto& line : lines) {
    auto events = adapter.translate(line);
    for (const auto& ev : events) {
      if (const auto* t = std::get_if<feed::TickEvent>(&ev)) {
        ++r.ticks;
        // A set insert per tick is a few tens of ns; it is in both builds.
        symbols.insert(t->symbol);
      }
    }
    applier.apply(events);
    ++r.frames;
  }
  pool.drain();
  const auto t1 = std::chrono::steady_clock::now();
  r.seconds = std::chrono::duration<double>(t1 - t0).count();

  r.symbols = symbols.size();
  for (const auto& sym : symbols) {
    for (const char* key : kFingerprintKeys) {
      auto v = store.get(sym, key);
      if (v && std::holds_alternative<double>(*v)) {
        const double d = std::get<double>(*v);
        if (std::isfinite(d)) { r.fingerprint += d; ++r.keysPresent; }
      }
    }
  }
  return r;
}

double percentile(std::vector<double> v, double p) {
  std::sort(v.begin(), v.end());
  if (v.empty()) return 0.0;
  // Linear interpolation between closest ranks (numpy's default).
  const double idx = p * static_cast<double>(v.size() - 1);
  const auto lo = static_cast<std::size_t>(std::floor(idx));
  const auto hi = static_cast<std::size_t>(std::ceil(idx));
  return v[lo] + (v[hi] - v[lo]) * (idx - static_cast<double>(lo));
}

} // namespace

int main(int argc, char** argv) {
  if (argc < 3) {
    std::fprintf(stderr, "usage: %s <capture.ndjson> <krn.conf> [runs] [warmup] [none|all]\n", argv[0]);
    return 2;
  }
  const std::string capturePath = argv[1];
  const std::string confPath = argv[2];
  const int runs = argc > 3 ? std::atoi(argv[3]) : 30;
  const int warmup = argc > 4 ? std::atoi(argv[4]) : 3;

  std::vector<std::string> lines;
  {
    std::ifstream in(capturePath);
    if (!in) { std::fprintf(stderr, "cannot open %s\n", capturePath.c_str()); return 2; }
    std::string line;
    while (std::getline(in, line))
      if (!line.empty()) lines.push_back(std::move(line));
  }
  if (lines.empty()) { std::fprintf(stderr, "empty capture\n"); return 2; }

  const std::string reads = argc > 5 ? argv[5] : "none";
  if (reads != "none" && reads != "all") {
    std::fprintf(stderr, "reads must be none or all, not %s\n", reads.c_str());
    return 2;
  }
  std::set<std::string> readSymbols;
  if (reads == "all") {
    // Untimed: a separate adapter, so the timed runs start from a fresh one.
    feed::ItchAdapter scan;
    for (const auto& line : lines)
      for (const auto& ev : scan.translate(line))
        if (const auto* t = std::get_if<feed::TickEvent>(&ev)) readSymbols.insert(t->symbol);
  }

  for (int i = 0; i < warmup; ++i) (void)runOnce(lines, confPath, readSymbols);

  std::vector<double> tps;
  RunResult first{};
  for (int i = 0; i < runs; ++i) {
    const RunResult r = runOnce(lines, confPath, readSymbols);
    if (i == 0) first = r;
    if (r.ticks != first.ticks || r.fingerprint != first.fingerprint) {
      std::fprintf(stderr, "run %d differs from run 0 (ticks %llu vs %llu)\n", i,
                   static_cast<unsigned long long>(r.ticks),
                   static_cast<unsigned long long>(first.ticks));
      return 1;
    }
    const double t = static_cast<double>(r.ticks) / r.seconds;
    tps.push_back(t);
    std::printf("run %d frames %llu ticks %llu seconds %.6f ticks_per_s %.1f ns_per_tick %.1f\n",
                i, static_cast<unsigned long long>(r.frames),
                static_cast<unsigned long long>(r.ticks), r.seconds, t, 1e9 / t);
  }
  std::printf("reads %s symbols_declared %zu\n", reads.c_str(), readSymbols.size());
  std::printf("summary runs %d warmup %d frames %llu ticks %llu symbols %zu "
              "ticks_per_s_median %.1f p10 %.1f p90 %.1f\n",
              runs, warmup, static_cast<unsigned long long>(first.frames),
              static_cast<unsigned long long>(first.ticks), first.symbols,
              percentile(tps, 0.5), percentile(tps, 0.1), percentile(tps, 0.9));
  std::printf("fingerprint keys_present %zu sum %.17g\n", first.keysPresent, first.fingerprint);
  return 0;
}
