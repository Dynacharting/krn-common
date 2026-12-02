#pragma once
#include <memory>
#include <string>
#include <cstddef>
#include <functional>
#include "krn/ob/FunctionalSnapshotSource.hpp"
#include "krn/ob/ObKey.hpp" // for Mode

namespace krn::ob {

class Provider {
public:
  Provider(std::shared_ptr<FunctionalSnapshotSource> src,
           std::size_t defPerLevels,
           std::size_t defAggLevels);

  // Resolve a single ob.* key for symbol; returns NaN if unknown/unavailable.
  double get(const std::string& symbol, const std::string& fullKey) const;

  // ENC-1894: resolve `fullKey` against a snapshot `capture` supplies (depth
  // and ladder mode as `get` would ask of the source). NaN for an unknown
  // key. Unlike `get`, a throw from `capture` propagates: an as-of read
  // older than the history kept must read empty, never as NaN data.
  using CaptureFn = std::function<Snapshot(std::size_t depth, Mode mode)>;
  double evalWith(const std::string& fullKey, const CaptureFn& capture) const;

private:
  double getImpl(const std::string& symbol, const std::string& fullKey) const;

  std::shared_ptr<FunctionalSnapshotSource> src_;
  std::size_t defPer_;
  std::size_t defAgg_;
};

} // namespace krn::ob
