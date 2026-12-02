#pragma once

#include <memory>
#include <string>

#include "krn/book/OrderBookManager.hpp"
#include "krn/ob/FunctionalSnapshotSource.hpp"
#include "krn/ob/ObProvider.hpp"

namespace krn::market {

// The market plugin's `ob.*` reader over one OrderBookManager: what
// MarketConnector registers under the `ob` namespace, built in one place so a
// test reads the book exactly as the engine does.
struct BookProvider {
  std::shared_ptr<OrderBookManager>             books;
  std::shared_ptr<ob::FunctionalSnapshotSource> source;
  std::shared_ptr<ob::Provider>                 provider;

  // One `ob.*` key of `symbol`. NaN (no data) for an unknown key, and
  // (ENC-1757) for a book that is not readable yet: a book_events replay that
  // has not reached its first Clear for the symbol
  // (OrderBookManager::bookReadable).
  double get(const std::string& symbol, const std::string& fullKey) const;
};

BookProvider makeBookProvider(std::shared_ptr<OrderBookManager> books);

} // namespace krn::market
