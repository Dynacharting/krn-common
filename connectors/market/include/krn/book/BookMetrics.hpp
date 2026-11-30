#pragma once

#include <atomic>
#include <cstdint>

namespace krn {

// -----------------------------------------------------------------------------
// OrderBookManager-local metrics (what your OrderBookManager.hpp expects)
// -----------------------------------------------------------------------------

struct MetricsSnapshot {
  uint64_t adds             = 0;
  uint64_t updates          = 0;
  uint64_t deletes          = 0;
  uint64_t events           = 0;

  uint64_t priorities       = 0;   // priority updates
  uint64_t snapshots        = 0;   // snapshot apply calls
  uint64_t summaries        = 0;   // level summaries
  uint64_t deltasPublished  = 0;   // event bus publishes

  uint64_t droppedStale     = 0;
  uint64_t droppedMalformed = 0;

  uint64_t seqGaps          = 0;
  uint64_t seqResets        = 0;   // onReset / epoch reset events
  uint64_t staleTransitions = 0;
};

class Metrics {
public:
  // Core action counters
  void incAdds()      { adds_.fetch_add(1, std::memory_order_relaxed); }
  void incUpdates()   { updates_.fetch_add(1, std::memory_order_relaxed); }
  void incDeletes()   { deletes_.fetch_add(1, std::memory_order_relaxed); }
  void incEvents()    { events_.fetch_add(1, std::memory_order_relaxed); }

  // Domain-specific extensions
  void incPriorities()      { priorities_.fetch_add(1, std::memory_order_relaxed); }
  void incSnapshots()       { snapshots_.fetch_add(1, std::memory_order_relaxed); }
  void incSummaries()       { summaries_.fetch_add(1, std::memory_order_relaxed); }
  void incDeltasPublished() { deltasPublished_.fetch_add(1, std::memory_order_relaxed); }

  // Gating / hygiene
  void incDroppedStale()     { droppedStale_.fetch_add(1, std::memory_order_relaxed); }
  void incDroppedMalformed() { droppedMalformed_.fetch_add(1, std::memory_order_relaxed); }

  // Sequencing
  void incSeqGap()   { seqGaps_.fetch_add(1, std::memory_order_relaxed); }
  void incSeqReset() { seqResets_.fetch_add(1, std::memory_order_relaxed); }

  // State transitions
  void incStaleTransition() { staleTransitions_.fetch_add(1, std::memory_order_relaxed); }

  MetricsSnapshot snapshot() const {
    MetricsSnapshot s;
    s.adds             = adds_.load(std::memory_order_relaxed);
    s.updates          = updates_.load(std::memory_order_relaxed);
    s.deletes          = deletes_.load(std::memory_order_relaxed);
    s.events           = events_.load(std::memory_order_relaxed);

    s.priorities       = priorities_.load(std::memory_order_relaxed);
    s.snapshots        = snapshots_.load(std::memory_order_relaxed);
    s.summaries        = summaries_.load(std::memory_order_relaxed);
    s.deltasPublished  = deltasPublished_.load(std::memory_order_relaxed);

    s.droppedStale     = droppedStale_.load(std::memory_order_relaxed);
    s.droppedMalformed = droppedMalformed_.load(std::memory_order_relaxed);

    s.seqGaps          = seqGaps_.load(std::memory_order_relaxed);
    s.seqResets        = seqResets_.load(std::memory_order_relaxed);
    s.staleTransitions = staleTransitions_.load(std::memory_order_relaxed);
    return s;
  }

private:
  std::atomic<uint64_t> adds_{0};
  std::atomic<uint64_t> updates_{0};
  std::atomic<uint64_t> deletes_{0};
  std::atomic<uint64_t> events_{0};

  std::atomic<uint64_t> priorities_{0};
  std::atomic<uint64_t> snapshots_{0};
  std::atomic<uint64_t> summaries_{0};
  std::atomic<uint64_t> deltasPublished_{0};

  std::atomic<uint64_t> droppedStale_{0};
  std::atomic<uint64_t> droppedMalformed_{0};

  std::atomic<uint64_t> seqGaps_{0};
  std::atomic<uint64_t> seqResets_{0};
  std::atomic<uint64_t> staleTransitions_{0};
};

} // namespace krn
