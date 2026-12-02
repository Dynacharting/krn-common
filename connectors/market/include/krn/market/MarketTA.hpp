// Market technical-analysis computations. Temporary home; moves into
// libkrn_connector_market in Step 7 of the engine/connector refactor.
#pragma once

#include <string>
#include <utility>
#include <vector>

#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "krn/AtomicStore.hpp"
#include "krn/market/SymbolHistory.hpp"
#include "krn/engine/IEventComputer.hpp"
#include "krn/market/MarketConfig.hpp"
#include "krn/market/MarketFieldMap.hpp"
#include "krn/util/Config.hpp"

namespace krn {

/**
 * Compute a suite of atomic values (statistics/indicators) for the given symbol
 * based on its price/volume history, storing results into AtomicStore.
 *
 * TA periods are read from cfg. Keys written depend on configured periods,
 * e.g. "sma_5", "sma_20" for cfg.taSMA={5,20}.
 *
 * Returns the computed (key, value) pairs so callers can notify listeners.
 */
std::vector<std::pair<std::string, ArgType>> computeAllAtomicValues(
    const std::string& symbol,
    const std::vector<TickEntry>& hist,
    AtomicStore& store,
    const market::MarketConfig& cfg = market::MarketConfig{}
);

// The same suite, without the store write: a pure function of `hist` (the
// window, oldest first) and `cfg`. `computeAllAtomicValues` is this plus one
// `setBatch` (ENC-1886).
std::vector<std::pair<std::string, ArgType>> computeTAValues(
    const std::vector<TickEntry>& hist,
    const market::MarketConfig& cfg = market::MarketConfig{}
);

// Per-symbol TA event computer. Owned by the market connector; one instance
// per dispatcher (state is not shared across dispatchers). The field-map
// argument tells the computer which field names to read for trade price /
// volume / bid / ask / timestamp on each tick.
//
// ENC-1486: the field names are no longer specifically JSON keys. `compute`
// takes an `engine::FieldSource`, so one implementation serves both
// `Dispatcher::onTick` (a rapidjson DOM) and `Dispatcher::onRecord` (a
// resolved `FieldSource`, no DOM). SPEC specs/2026-10-14-krn-data-layer/SPEC.md
// D1 forbids a second implementation, and a record-shaped overload of the
// extraction below would have been one — with the two free to drift, which is
// precisely what would let a graph tell which ingress fed it.
//
// AS OF EVENT TIME (ENC-1886, after krn ENC-1843; chart-fill SPEC M6: a bar
// reads each field as of its own last event time, so live equals the fill).
// Every output for a tick is a function of the window of the last
// `taHistoryMax` ticks ending at it, in EVENT-TIME order (equal times keep
// their arrival order; an untimed tick joins the newest time) — exactly what
// an event-time-ordered replay computes. So the computer keeps its ticks in
// event-time order and writes each output as a version at its tick's time
// (`ComputeContext::setVersions`). A LATE tick is inserted at its own time,
// and the versions of every tick whose window it entered (itself and the next
// `taHistoryMax - 1`) are recomputed and rewritten; a tick past that has the
// same window as before. bid, ask, spread and timestamp come from the tick
// alone and are written with `setAt`. Declared `FillDeclaration::asOfWrites`
// (MarketConnector.cpp).
//
// What is kept, per symbol: the ticks at or after the store's retention
// cutoff over this symbol's declared lookbacks, the newest one before it (the
// version in force at the cutoff), and the `taHistoryMax - 1` before that
// (its window). With no lookback declared, only the newest tick's window.
// Older ticks are dropped. A version whose window would need a dropped tick
// (a late tick below what was dropped) is not known, so it is not written —
// refused, never approximated; the store answers that time as it answers any
// time older than it keeps. Ticks sharing one event time are trimmed to that
// time's last `taHistoryMax` (exact: no window reaches further into it).
// Hard cap: `max(kMaxKeptTimes, store maxAsOfVersions()) + taHistoryMax`
// distinct event times, so every time whose version the store can still hold
// keeps its window; with the trim, at most `taHistoryMax` ticks per time.
class MarketTickComputer final : public engine::IEventComputer {
public:
  // A safety cap on kept event times per symbol beyond the windows (a reader
  // whose floor never advances never ages out). At least the store's own
  // version cap (krn `kMaxAsOfVersions`, the same size by default).
  static constexpr std::size_t kMaxKeptTimes = 100'000;

  // Default field-map (NASDAQ-style names) for callers that don't have a
  // configured one — primarily test code.
  explicit MarketTickComputer(const util::Config& cfg,
                              market::MarketConfig ta = market::MarketConfig{});

  // Explicit field-map. Used by MarketConnector when it threads the
  // connector-owned MarketFieldMap into the EventComputerRegistry factory.
  MarketTickComputer(const util::Config& cfg, market::MarketFieldMap fieldMap,
                     market::MarketConfig ta = market::MarketConfig{});

  std::string_view eventType() const override { return "tick"; }
  void compute(const std::string& symbol,
               const engine::FieldSource& fields,
               engine::ComputeContext& ctx) override;

private:
  struct KeptTick {
    std::int64_t timeNs { 0 };
    TickEntry    entry  {};
  };
  // One symbol's ticks in event-time order. compute() may be entered
  // concurrently (IEventComputer's contract): `mx` is held across the store
  // writes too, so one symbol's versions land in order.
  struct SymbolState {
    std::mutex                      mx;
    std::deque<KeptTick>            kept;
    std::size_t                     times { 0 };     // distinct event times in `kept`
    std::size_t                     dropped { 0 };   // ticks dropped from the front
    std::int64_t                    droppedMaxNs { std::numeric_limits<std::int64_t>::min() };
    std::unordered_set<std::string> written;         // keys ever written
    // The merged retention of this symbol's declared lookbacks, re-read only
    // when the store's lookback generation moves (floors are read live).
    const AtomicStore*              retStore { nullptr };
    std::uint64_t                   retGen { 0 };
    AsOfRetention                   retention {};
  };

  // The outputs for the tick at `i`, or false when its window needs a
  // dropped tick (not known).
  bool resultsAt(const SymbolState& s, std::size_t i,
                 std::vector<TickEntry>& window,
                 std::vector<std::pair<std::string, ArgType>>& out) const;

  market::MarketConfig                               _ta;
  market::MarketFieldMap                             _fieldMap;
  std::unordered_map<std::string, std::unique_ptr<SymbolState>> _symbols;
  std::unordered_set<std::string>                    _skipFields;
  mutable std::shared_mutex                          _histMutex;   // guards _symbols
  std::size_t                                        _maxHistory;
  std::size_t                                        _maxSymbols;
};

} // namespace krn
