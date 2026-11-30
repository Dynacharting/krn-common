#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#ifdef KRN_HAS_SSL
#include <boost/asio/ssl.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket/ssl.hpp>
#endif

#include "krn/feed/FeedEvent.hpp"
#include "krn/feed/IngressApplier.hpp"

namespace krn {

class Dispatcher;
class OrderBookManager;

namespace feed { class IFeedAdapter; }

namespace ws {

/// Connects to an external WebSocket feed, delegates message translation to a
/// pluggable IFeedAdapter, and routes the resulting FeedEvents to
/// Dispatcher + OrderBookManager through a feed::IngressApplier (one frame per
/// WS message), which notifies `observers` (ENC-1645).
///
/// Supports ws:// (plain) and wss:// (TLS, requires KRN_HAS_SSL).
/// Auto-reconnects with bounded exponential backoff on any failure of the
/// connection chain (resolve, TCP connect, TLS/WS handshake, subscribe write,
/// read) until a connection succeeds or stop() is called (ENC-1669). Each
/// attempt logs `WsFeedClient.reconnect` and hits `feed_ws.reconnect_attempt`.
class WsFeedClient : public std::enable_shared_from_this<WsFeedClient> {
public:
  WsFeedClient(boost::asio::io_context& ioc,
               Dispatcher* dispatcher,
               OrderBookManager* obManager,
               const std::string& url,
               std::unique_ptr<feed::IFeedAdapter> adapter,
               std::vector<std::string> symbols = {"*"},
               std::shared_ptr<feed::FlowObserverRegistry> observers = nullptr);

  void start();
  void stop();

  /// Backoff for reconnects: attempt n (1-based) waits min(initial * 2^(n-1),
  /// max). Defaults 1s / 30s. Call before start().
  void setReconnectBackoff(std::chrono::milliseconds initial,
                           std::chrono::milliseconds max);

  /// Reconnect attempts scheduled since the last successful connect (0 while
  /// connected). Safe to read from any thread.
  int reconnectAttempts() const { return reconnectAttempts_.load(); }

private:
  // ---- URL parsing ----
  struct Url {
    bool tls = false;
    std::string host;
    std::string port;
    std::string target;
  };
  static Url parseUrl(const std::string& url);

  // ---- Connection lifecycle ----
  void doResolve();
  void onResolve(boost::beast::error_code ec,
                 boost::asio::ip::tcp::resolver::results_type results);
  void onTcpConnect(boost::beast::error_code ec,
                    boost::asio::ip::tcp::resolver::results_type::endpoint_type ep);
  void onSslHandshake(boost::beast::error_code ec);
  void onWsHandshake(boost::beast::error_code ec);

  // ---- Read loop ----
  void doRead();
  void onRead(boost::beast::error_code ec, std::size_t bytes);

  // ---- Chain generation ----
  // Every handler of the connection chain is bound through guarded(), which
  // drops the completion if start()/stop() has begun a new generation since
  // the op was issued. gen_ is touched only on strand_.
  template <class... Args>
  auto guarded(void (WsFeedClient::*fn)(Args...)) {
    return [self = shared_from_this(), gen = gen_, fn](Args... args) {
      if (gen != self->gen_) return;
      ((*self).*fn)(std::move(args)...);
    };
  }
  std::uint64_t gen_{0};

  // ---- Reconnect ----
  void scheduleReconnect(const char* reason);
  void resetStreams();

  // ---- Error ----
  // Logs the failure and schedules a reconnect (unless stopping). Every
  // connection-chain failure goes through here, so no transient failure can
  // end the chain without a retry. (A wss:// URL on a build without
  // KRN_HAS_SSL is a configuration error: it logs once and does not retry.)
  void fail(boost::beast::error_code ec, const char* where);

  // ---- Message handling ----
  void handleMessage(const std::string& text);

  // ---- ASIO plumbing ----
  boost::asio::io_context& ioc_;
  boost::asio::strand<boost::asio::io_context::executor_type> strand_;
  boost::asio::ip::tcp::resolver resolver_;
  boost::asio::steady_timer reconnectTimer_;

  // Plain WS stream
  using PlainWs = boost::beast::websocket::stream<boost::beast::tcp_stream>;
  std::unique_ptr<PlainWs> ws_;

#ifdef KRN_HAS_SSL
  // TLS WS stream
  boost::asio::ssl::context sslCtx_;
  using SslWs = boost::beast::websocket::stream<
      boost::beast::ssl_stream<boost::beast::tcp_stream>>;
  std::unique_ptr<SslWs> wss_;
#endif

  boost::beast::flat_buffer buffer_;

  // ---- Core dependencies (not owned) ----
  Dispatcher* dispatcher_;
  OrderBookManager* obManager_;

  // ---- Frame application (seq gate, book, ticks, flow observers) ----
  feed::IngressApplier applier_;

  // ---- Feed adapter (protocol translation) ----
  std::unique_ptr<feed::IFeedAdapter> adapter_;

  // ---- Config ----
  Url url_;
  std::vector<std::string> subscribeSymbols_;

  // ---- Lifecycle ----
  std::atomic<bool> stopping_{false};
  std::atomic<int> reconnectAttempts_{0};
  std::chrono::milliseconds reconnectInitial_{1000};
  std::chrono::milliseconds reconnectMax_{30000};
};

} // namespace ws
} // namespace krn
