// ENC-1669: WsFeedClient must keep retrying after a refused connect.
//
// Before the fix only a failed *read* scheduled a reconnect; a refused TCP
// connect (or a failed resolve/handshake) logged once and ended the chain, so
// a feed that was down for longer than one reconnect interval was never
// reconnected. This drives the real client against a real localhost port:
// refused several times, then a listener appears and the client must connect,
// complete the WebSocket handshake and send its subscribe message.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>

#include <boost/asio.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include "krn/feed/IFeedAdapter.hpp"
#include "krn/market/WsFeedClient.hpp"
#include "krn/util/Metrics.hpp"

namespace {

namespace net       = boost::asio;
namespace beast     = boost::beast;
namespace websocket = beast::websocket;
using tcp           = net::ip::tcp;
using namespace std::chrono_literals;

class NullAdapter : public krn::feed::IFeedAdapter {
public:
  std::vector<krn::feed::FeedEvent> translate(const std::string&) override { return {}; }
  std::string subscribeMessage(const std::vector<std::string>&) override {
    return R"({"action":"subscribe","test":"ENC-1669"})";
  }
};

// A loopback port with nothing listening on it: bind :0, read the port, close.
unsigned short refusedPort() {
  net::io_context ioc;
  tcp::acceptor a(ioc, tcp::endpoint(net::ip::make_address("127.0.0.1"), 0));
  auto port = a.local_endpoint().port();
  a.close();
  return port;
}

template <class Pred>
bool waitFor(Pred pred, std::chrono::milliseconds timeout) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(5ms);
  }
  return pred();
}

double counter(const std::string& name) {
  auto c = krn::util::MetricRegistry::instance().snapshotCounters();
  auto it = c.find(name);
  return it == c.end() ? 0.0 : it->second;
}

TEST(WsFeedClientReconnect, RefusedConnectsAreRetriedUntilSuccess) {
  const unsigned short port = refusedPort();
  const double attemptsBefore = counter("feed_ws.reconnect_attempt");

  net::io_context ioc;
  auto work = net::make_work_guard(ioc);
  std::thread runner([&] { ioc.run(); });

  auto client = std::make_shared<krn::ws::WsFeedClient>(
      ioc, nullptr, nullptr,
      "ws://127.0.0.1:" + std::to_string(port) + "/feed",
      std::make_unique<NullAdapter>());
  client->setReconnectBackoff(10ms, 40ms);
  client->start();

  // The feed is down: the initial connect and several reconnects are refused.
  // The old client stopped after the first refusal and never got past 1.
  ASSERT_TRUE(waitFor([&] { return client->reconnectAttempts() >= 4; }, 5s))
      << "client stopped retrying after " << client->reconnectAttempts()
      << " refused attempt(s)";
  EXPECT_GE(counter("feed_ws.reconnect_attempt") - attemptsBefore, 4.0);

  // The feed comes back on the same port.
  net::io_context srvIoc;
  tcp::acceptor acceptor(srvIoc);
  tcp::endpoint ep(net::ip::make_address("127.0.0.1"), port);
  acceptor.open(ep.protocol());
  acceptor.set_option(net::socket_base::reuse_address(true));
  acceptor.bind(ep);
  acceptor.listen();

  auto served = std::async(std::launch::async, [&]() -> std::string {
    tcp::socket sock(srvIoc);
    acceptor.accept(sock);
    websocket::stream<tcp::socket> ws(std::move(sock));
    ws.accept();
    beast::flat_buffer buf;
    ws.read(buf);
    std::string msg = beast::buffers_to_string(buf.cdata());
    // Hold the connection open until the client stops.
    beast::error_code ec;
    beast::flat_buffer drain;
    ws.read(drain, ec);
    return msg;
  });

  // Backoff is capped at 40ms, so the next attempt lands well inside this.
  ASSERT_TRUE(waitFor([&] { return client->reconnectAttempts() == 0; }, 5s))
      << "client never reconnected; attempts=" << client->reconnectAttempts();

  client->stop();
  ASSERT_EQ(served.wait_for(5s), std::future_status::ready);
  EXPECT_EQ(served.get(), R"({"action":"subscribe","test":"ENC-1669"})");

  // Stopped: no further attempts are scheduled.
  const int after = client->reconnectAttempts();
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(client->reconnectAttempts(), after);

  work.reset();
  ioc.stop();
  runner.join();
}

TEST(WsFeedClientReconnect, StopWhileRetryingEndsTheChain) {
  const unsigned short port = refusedPort();

  net::io_context ioc;
  auto work = net::make_work_guard(ioc);
  std::thread runner([&] { ioc.run(); });

  auto client = std::make_shared<krn::ws::WsFeedClient>(
      ioc, nullptr, nullptr,
      "ws://127.0.0.1:" + std::to_string(port) + "/feed",
      std::make_unique<NullAdapter>());
  client->setReconnectBackoff(10ms, 20ms);
  client->start();

  ASSERT_TRUE(waitFor([&] { return client->reconnectAttempts() >= 2; }, 5s));
  client->stop();
  std::this_thread::sleep_for(50ms);
  const int after = client->reconnectAttempts();
  std::this_thread::sleep_for(150ms);
  EXPECT_EQ(client->reconnectAttempts(), after);

  work.reset();
  ioc.stop();
  runner.join();
}

} // namespace
