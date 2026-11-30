#include "krn/market/WsFeedClient.hpp"

#include "krn/feed/IFeedAdapter.hpp"
#include "krn/Dispatcher.hpp"
#include "krn/book/OrderBookManager.hpp"
#include "krn/Event.hpp"
#include "krn/util/Logger.hpp"
#include "krn/util/Metrics.hpp"

#include <boost/beast/core/buffers_to_string.hpp>

#include <algorithm>

namespace krn::ws {

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
using tcp           = net::ip::tcp;

// ---------------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------------
WsFeedClient::WsFeedClient(net::io_context& ioc,
                           Dispatcher* dispatcher,
                           OrderBookManager* obManager,
                           const std::string& url,
                           std::unique_ptr<feed::IFeedAdapter> adapter,
                           std::vector<std::string> symbols,
                           std::shared_ptr<feed::FlowObserverRegistry> observers)
  : ioc_(ioc)
  , strand_(net::make_strand(ioc))
  , resolver_(strand_)
  , reconnectTimer_(strand_)
#ifdef KRN_HAS_SSL
  , sslCtx_(boost::asio::ssl::context::tlsv12_client)
#endif
  , dispatcher_(dispatcher)
  , obManager_(obManager)
  , applier_(dispatcher, obManager, std::move(observers))
  , adapter_(std::move(adapter))
  , subscribeSymbols_(std::move(symbols))
{
  url_ = parseUrl(url);

#ifdef KRN_HAS_SSL
  // Use the system's default certificate store for TLS verification.
  sslCtx_.set_default_verify_paths();
  sslCtx_.set_verify_mode(boost::asio::ssl::verify_peer);
#endif
}

// ---------------------------------------------------------------------------
// URL parsing
// ---------------------------------------------------------------------------
WsFeedClient::Url WsFeedClient::parseUrl(const std::string& url) {
  Url u;
  std::string rest;

  if (url.substr(0, 6) == "wss://") {
    u.tls = true;
    rest = url.substr(6);
  } else if (url.substr(0, 5) == "ws://") {
    u.tls = false;
    rest = url.substr(5);
  } else {
    throw std::runtime_error("WsFeedClient: URL must start with ws:// or wss://");
  }

  // Split host[:port]/target
  auto slashPos = rest.find('/');
  std::string hostPort = (slashPos != std::string::npos) ? rest.substr(0, slashPos) : rest;
  u.target = (slashPos != std::string::npos) ? rest.substr(slashPos) : "/";

  auto colonPos = hostPort.rfind(':');
  if (colonPos != std::string::npos) {
    u.host = hostPort.substr(0, colonPos);
    u.port = hostPort.substr(colonPos + 1);
  } else {
    u.host = hostPort;
    u.port = u.tls ? "443" : "80";
  }

  return u;
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------
void WsFeedClient::start() {
  stopping_.store(false);
  reconnectAttempts_ = 0;

  krn::util::logger().log(krn::util::LogLevel::Info,
    "WsFeedClient.start",
    {{"host", url_.host}, {"port", url_.port},
     {"target", url_.target}, {"tls", url_.tls ? "true" : "false"}});

  net::post(strand_, [self = shared_from_this()]{
    ++self->gen_;  // a new chain: anything still queued from an older one is ignored
    self->doResolve();
  });
}

void WsFeedClient::stop() {
  stopping_.store(true);

  net::post(strand_, [self = shared_from_this()]{
    // Retire the current chain first: the completions the cancels below
    // queue are dropped by guarded() instead of reaching fail(), so a stop
    // neither logs a spurious error nor (after a start()) arms a second
    // reconnect chain beside the new one.
    ++self->gen_;
    self->reconnectTimer_.cancel();
    self->resolver_.cancel();

    beast::error_code ec;
    // A connect or handshake in flight: cancel it rather than let it finish
    // and land on a stopped client.
    if (self->ws_ && !self->ws_->is_open()) {
      beast::get_lowest_layer(*self->ws_).cancel();
    }
#ifdef KRN_HAS_SSL
    if (self->wss_ && !self->wss_->is_open()) {
      beast::get_lowest_layer(*self->wss_).cancel();
    }
#endif
    if (self->ws_ && self->ws_->is_open()) {
      self->ws_->close(websocket::close_code::normal, ec);
    }
#ifdef KRN_HAS_SSL
    if (self->wss_ && self->wss_->is_open()) {
      self->wss_->close(websocket::close_code::normal, ec);
    }
#endif
  });
}

void WsFeedClient::resetStreams() {
  ws_.reset();
#ifdef KRN_HAS_SSL
  wss_.reset();
#endif
  buffer_.clear();
}

// ---------------------------------------------------------------------------
// Connection chain
// ---------------------------------------------------------------------------
void WsFeedClient::doResolve() {
  if (stopping_.load()) return;

  resetStreams();

  resolver_.async_resolve(url_.host, url_.port,
    guarded(&WsFeedClient::onResolve));
}

void WsFeedClient::onResolve(beast::error_code ec, tcp::resolver::results_type results) {
  if (ec) return fail(ec, "resolve");
  if (stopping_.load()) return;

  // Create the appropriate stream
  if (url_.tls) {
#ifdef KRN_HAS_SSL
    wss_ = std::make_unique<SslWs>(strand_, sslCtx_);
    // SNI hostname
    if (!SSL_set_tlsext_host_name(wss_->next_layer().native_handle(), url_.host.c_str())) {
      return fail(beast::error_code(static_cast<int>(::ERR_get_error()),
                                     net::error::get_ssl_category()), "sni");
    }
    beast::get_lowest_layer(*wss_).expires_after(std::chrono::seconds(30));
    beast::get_lowest_layer(*wss_).async_connect(results,
      guarded(&WsFeedClient::onTcpConnect));
#else
    krn::util::logger().log(krn::util::LogLevel::Error,
      "WsFeedClient: wss:// requires KRN_HAS_SSL (install libssl-dev and rebuild)");
    return;
#endif
  } else {
    ws_ = std::make_unique<PlainWs>(strand_);
    beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));
    beast::get_lowest_layer(*ws_).async_connect(results,
      guarded(&WsFeedClient::onTcpConnect));
  }
}

void WsFeedClient::onTcpConnect(beast::error_code ec,
                                tcp::resolver::results_type::endpoint_type) {
  if (ec) return fail(ec, "tcp_connect");
  if (stopping_.load()) return;

  if (url_.tls) {
#ifdef KRN_HAS_SSL
    beast::get_lowest_layer(*wss_).expires_after(std::chrono::seconds(30));
    wss_->next_layer().async_handshake(boost::asio::ssl::stream_base::client,
      guarded(&WsFeedClient::onSslHandshake));
#endif
  } else {
    // Skip SSL, go straight to WS handshake
    onSslHandshake({});
  }
}

void WsFeedClient::onSslHandshake(beast::error_code ec) {
  if (ec) return fail(ec, "ssl_handshake");
  if (stopping_.load()) return;

  // Set WS options and perform handshake
  auto hostHeader = url_.host + ":" + url_.port;

  if (url_.tls) {
#ifdef KRN_HAS_SSL
    beast::get_lowest_layer(*wss_).expires_never();
    // The TCP deadline is off from here; this gives the upgrade a 30s
    // deadline so a peer that never answers it fails into a retry.
    wss_->set_option(websocket::stream_base::timeout::suggested(
        beast::role_type::client));
    wss_->set_option(websocket::stream_base::decorator(
      [](websocket::request_type& req) {
        req.set(boost::beast::http::field::user_agent, "gma-feed-client");
      }));
    wss_->async_handshake(hostHeader, url_.target,
      guarded(&WsFeedClient::onWsHandshake));
#endif
  } else {
    beast::get_lowest_layer(*ws_).expires_never();
    // The TCP deadline is off from here; this gives the upgrade a 30s
    // deadline so a peer that never answers it fails into a retry.
    ws_->set_option(websocket::stream_base::timeout::suggested(
        beast::role_type::client));
    ws_->set_option(websocket::stream_base::decorator(
      [](websocket::request_type& req) {
        req.set(boost::beast::http::field::user_agent, "gma-feed-client");
      }));
    ws_->async_handshake(hostHeader, url_.target,
      guarded(&WsFeedClient::onWsHandshake));
  }
}

void WsFeedClient::onWsHandshake(beast::error_code ec) {
  if (ec) return fail(ec, "ws_handshake");
  if (stopping_.load()) return;

  reconnectAttempts_ = 0;

  krn::util::logger().log(krn::util::LogLevel::Info,
    "WsFeedClient.connected",
    {{"host", url_.host}, {"target", url_.target}});
  KRN_METRIC_HIT("feed_ws.connected");

  // The adapter outlives the connection; let it drop per-stream state.
  adapter_->onConnected();

  // Send subscribe message — adapter controls the wire format
  auto msg = std::make_shared<std::string>(
      adapter_->subscribeMessage(subscribeSymbols_));

  auto writeCb = [self = shared_from_this(), gen = gen_, msg](beast::error_code ec2, std::size_t) {
    if (gen != self->gen_) return;
    if (ec2) return self->fail(ec2, "subscribe_write");
    self->doRead();
  };

  if (url_.tls) {
#ifdef KRN_HAS_SSL
    wss_->text(true);
    wss_->async_write(net::buffer(*msg), std::move(writeCb));
#endif
  } else {
    ws_->text(true);
    ws_->async_write(net::buffer(*msg), std::move(writeCb));
  }
}

// ---------------------------------------------------------------------------
// Read loop
// ---------------------------------------------------------------------------
void WsFeedClient::doRead() {
  if (stopping_.load()) return;

  auto readCb = guarded(&WsFeedClient::onRead);

  if (url_.tls) {
#ifdef KRN_HAS_SSL
    wss_->async_read(buffer_, std::move(readCb));
#endif
  } else {
    ws_->async_read(buffer_, std::move(readCb));
  }
}

void WsFeedClient::onRead(beast::error_code ec, std::size_t) {
  if (ec) {
    if (ec == websocket::error::closed) {
      krn::util::logger().log(krn::util::LogLevel::Warn,
        "WsFeedClient: feed connection closed");
      scheduleReconnect("closed");
    } else {
      fail(ec, "read");
    }
    return;
  }

  auto text = beast::buffers_to_string(buffer_.cdata());
  buffer_.consume(buffer_.size());

  KRN_METRIC_HIT("feed_ws.msg_in");

  try {
    handleMessage(text);
  } catch (const std::exception& ex) {
    krn::util::logger().log(krn::util::LogLevel::Warn,
      "WsFeedClient.handleMessage exception",
      {{"err", ex.what()}});
  }

  doRead();
}

// ---------------------------------------------------------------------------
// Reconnect
// ---------------------------------------------------------------------------
void WsFeedClient::setReconnectBackoff(std::chrono::milliseconds initial,
                                       std::chrono::milliseconds max) {
  if (initial.count() < 1) initial = std::chrono::milliseconds(1);
  if (max < initial) max = initial;
  reconnectInitial_ = initial;
  reconnectMax_ = max;
}

// Every failure of the connection chain lands here (via fail() or a clean
// close in onRead). Before ENC-1669 only onRead called this, so a refused
// connect, a failed resolve or a failed handshake logged once and ended the
// chain: the feed stayed down with no further attempt and no error.
void WsFeedClient::scheduleReconnect(const char* reason) {
  if (stopping_.load()) return;

  int prior = reconnectAttempts_.fetch_add(1);
  int attempt = prior + 1;

  // initial * 2^prior, capped at max. Shift bounded so it cannot overflow.
  auto delay = reconnectMax_;
  if (prior >= 0 && prior < 20) {
    delay = std::min(
        std::chrono::milliseconds(reconnectInitial_.count() * (1LL << prior)),
        reconnectMax_);
  }

  krn::util::logger().log(krn::util::LogLevel::Info,
    "WsFeedClient.reconnect",
    {{"reason", reason},
     {"delayMs", std::to_string(delay.count())},
     {"attempt", std::to_string(attempt)}});
  KRN_METRIC_HIT("feed_ws.reconnect_attempt");

  reconnectTimer_.expires_after(delay);
  reconnectTimer_.async_wait([self = shared_from_this(), gen = gen_](beast::error_code ec) {
    if (ec || gen != self->gen_ || self->stopping_.load()) return;
    self->doResolve();
  });
}

void WsFeedClient::fail(beast::error_code ec, const char* where) {
  krn::util::logger().log(krn::util::LogLevel::Error,
    "WsFeedClient failure",
    {{"where", where}, {"err", ec.message()}});
  KRN_METRIC_HIT("feed_ws.error");
  scheduleReconnect(where);
}

// ---------------------------------------------------------------------------
// Message handling — delegate to adapter, apply the resulting frame through
// the IngressApplier (seq gate, TickEvent -> Dispatcher, Ob* -> manager,
// flow observers). ENC-1645 moved the routing there unchanged.
// ---------------------------------------------------------------------------
void WsFeedClient::handleMessage(const std::string& text) {
  auto events = adapter_->translate(text);
  applier_.apply(events);
}

} // namespace krn::ws
