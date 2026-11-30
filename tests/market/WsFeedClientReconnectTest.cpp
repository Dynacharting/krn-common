// ENC-1669: WsFeedClient must keep retrying after a refused connect.
//
// Before the fix only a failed *read* scheduled a reconnect; a refused TCP
// connect (or a failed resolve/handshake) logged once and ended the chain, so
// a feed that was down for longer than one reconnect interval was never
// reconnected. These drive the real client against a real loopback port.
//
// The port comes from binding :0 and closing it, so it is in the ephemeral
// range: another process could take it before the test re-listens on it. That
// is a rare flake, accepted here; nothing portable binds outside that range.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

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

constexpr const char* kSubscribe = R"({"action":"subscribe","test":"ENC-1669"})";

class NullAdapter : public krn::feed::IFeedAdapter {
public:
  std::vector<krn::feed::FeedEvent> translate(const std::string&) override { return {}; }
  std::string subscribeMessage(const std::vector<std::string>&) override { return kSubscribe; }
};

// A loopback port with nothing listening on it.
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

// The client under test plus the io thread it runs on. Teardown is in the
// destructor so a failed ASSERT cannot leave a joinable thread behind.
struct ClientRig {
  net::io_context ioc;
  net::executor_work_guard<net::io_context::executor_type> work{ioc.get_executor()};
  std::thread runner{[this] { ioc.run(); }};
  std::shared_ptr<krn::ws::WsFeedClient> client;

  ClientRig(unsigned short port, std::chrono::milliseconds initial,
            std::chrono::milliseconds max) {
    client = std::make_shared<krn::ws::WsFeedClient>(
        ioc, nullptr, nullptr,
        "ws://127.0.0.1:" + std::to_string(port) + "/feed",
        std::make_unique<NullAdapter>());
    client->setReconnectBackoff(initial, max);
  }
  ~ClientRig() {
    client->stop();
    work.reset();
    ioc.stop();
    runner.join();
  }
};

// An async WebSocket server on a fixed port: accepts any number of clients,
// records each one's first message, and holds the connection open. Its own
// io thread is stopped and joined in the destructor, whatever state it is in.
struct FeedServer {
  net::io_context ioc;
  tcp::acceptor acceptor{ioc};
  std::thread runner;
  std::mutex mu;
  std::vector<std::string> firstMessages;
  std::atomic<int> accepted{0};
  std::vector<std::shared_ptr<websocket::stream<tcp::socket>>> conns;

  explicit FeedServer(unsigned short port) {
    tcp::endpoint ep(net::ip::make_address("127.0.0.1"), port);
    acceptor.open(ep.protocol());
    acceptor.set_option(net::socket_base::reuse_address(true));
    acceptor.bind(ep);
    acceptor.listen();
    doAccept();
    runner = std::thread([this] { ioc.run(); });
  }
  ~FeedServer() {
    ioc.stop();
    runner.join();
  }

  void doAccept() {
    acceptor.async_accept([this](beast::error_code ec, tcp::socket sock) {
      if (ec) return;
      ++accepted;
      auto ws = std::make_shared<websocket::stream<tcp::socket>>(std::move(sock));
      conns.push_back(ws);
      ws->async_accept([this, ws](beast::error_code ec2) {
        if (ec2) return;
        auto buf = std::make_shared<beast::flat_buffer>();
        ws->async_read(*buf, [this, ws, buf](beast::error_code ec3, std::size_t) {
          if (ec3) return;
          std::lock_guard<std::mutex> lk(mu);
          firstMessages.push_back(beast::buffers_to_string(buf->cdata()));
        });
      });
      doAccept();
    });
  }

  std::vector<std::string> messages() {
    std::lock_guard<std::mutex> lk(mu);
    return firstMessages;
  }
};

TEST(WsFeedClientReconnect, RefusedConnectsAreRetriedUntilSuccess) {
  const unsigned short port = refusedPort();
  const double attemptsBefore = counter("feed_ws.reconnect_attempt");

  ClientRig rig(port, 10ms, 40ms);
  rig.client->start();

  // The feed is down: the initial connect and several reconnects are refused.
  // The old client stopped after the first refusal and never got past 1.
  ASSERT_TRUE(waitFor([&] { return rig.client->reconnectAttempts() >= 4; }, 5s))
      << "client stopped retrying after " << rig.client->reconnectAttempts()
      << " refused attempt(s)";
  EXPECT_GE(counter("feed_ws.reconnect_attempt") - attemptsBefore, 4.0);

  // The feed comes back on the same port.
  FeedServer server(port);

  // Backoff is capped at 40ms, so the next attempt lands well inside this.
  ASSERT_TRUE(waitFor([&] { return server.messages().size() == 1; }, 5s))
      << "client never reconnected; attempts=" << rig.client->reconnectAttempts();
  EXPECT_EQ(server.messages().front(), kSubscribe);
  EXPECT_EQ(rig.client->reconnectAttempts(), 0);  // reset by the successful connect
  EXPECT_EQ(server.accepted.load(), 1);

  // Stopped: no further attempts are scheduled.
  rig.client->stop();
  std::this_thread::sleep_for(50ms);
  const int after = rig.client->reconnectAttempts();
  std::this_thread::sleep_for(150ms);
  EXPECT_EQ(rig.client->reconnectAttempts(), after);
}

TEST(WsFeedClientReconnect, StopWhileRetryingEndsTheChain) {
  const unsigned short port = refusedPort();
  ClientRig rig(port, 10ms, 20ms);
  rig.client->start();

  ASSERT_TRUE(waitFor([&] { return rig.client->reconnectAttempts() >= 2; }, 5s));
  rig.client->stop();
  std::this_thread::sleep_for(50ms);
  const int after = rig.client->reconnectAttempts();
  std::this_thread::sleep_for(150ms);
  EXPECT_EQ(rig.client->reconnectAttempts(), after);
}

// stop() then start() on a connected client must leave exactly one chain. The
// cancelled read of the old connection used to come back through fail() and
// arm a second reconnect chain beside the new one, and the two then tore down
// each other's streams in a loop.
TEST(WsFeedClientReconnect, StopThenStartRunsOneChain) {
  const unsigned short port = refusedPort();
  FeedServer server(port);
  ClientRig rig(port, 10ms, 20ms);

  rig.client->start();
  ASSERT_TRUE(waitFor([&] { return server.messages().size() == 1; }, 5s));

  rig.client->stop();
  rig.client->start();
  ASSERT_TRUE(waitFor([&] { return server.messages().size() == 2; }, 5s));

  // Well over the 20ms backoff cap: a second chain would reconnect many times.
  std::this_thread::sleep_for(300ms);
  EXPECT_EQ(server.accepted.load(), 2);
  EXPECT_EQ(server.messages().size(), 2u);
  EXPECT_EQ(rig.client->reconnectAttempts(), 0);
}

} // namespace
