#!/usr/bin/env python3
"""ENC-1940 regression test: krn_server honours KRN_FEED_URL.

tools/stack.sh exported KRN_FEED_URL and the docs named it, but krn_server
never read it: a run with only the env set bound the feedPort listener and
received nothing, with no word in the log. This drives the real binary against
a stdlib WebSocket server standing in for the feed, in three cases:

  env      config with no ingress, KRN_FEED_URL + KRN_FEED_SYMBOLS set: the
           server must dial that URL and send the itch subscribe frame for
           exactly those symbols.
  explicit config declaring ingress.N.*, KRN_FEED_URL set: the config wins,
           the URL is NOT dialed, and the log says config.env_ignored.
  none     config with no ingress and no env: the log says
           config.no_feed_source.

Usage: feed_url_env_test.py <path-to-krn_server>
"""

import base64
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

BOOT_TIMEOUT_S = 25
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
FEED_PATH = "/feed-enc1940"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def recv_exact(conn, n):
    buf = b""
    while len(buf) < n:
        chunk = conn.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed")
        buf += chunk
    return buf


def read_frame(conn):
    """One client frame (clients always mask). Returns (opcode, payload)."""
    b0, b1 = recv_exact(conn, 2)
    opcode = b0 & 0x0F
    n = b1 & 0x7F
    if n == 126:
        n = int.from_bytes(recv_exact(conn, 2), "big")
    elif n == 127:
        n = int.from_bytes(recv_exact(conn, 8), "big")
    mask = recv_exact(conn, 4) if b1 & 0x80 else b"\0\0\0\0"
    data = recv_exact(conn, n)
    return opcode, bytes(c ^ mask[i % 4] for i, c in enumerate(data))


def send_text(conn, text):
    data = text.encode()
    head = bytes([0x81])
    if len(data) < 126:
        head += bytes([len(data)])
    else:
        head += bytes([126]) + len(data).to_bytes(2, "big")
    conn.sendall(head + data)


class FakeFeed:
    """Accepts WebSocket upgrades; records each request path and first frame."""

    def __init__(self):
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(8)
        self.sock.settimeout(0.5)
        self.port = self.sock.getsockname()[1]
        self.paths = []
        self.subscribes = []
        self.stop = False
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.stop:
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            try:
                self.serve(conn)
            except Exception:
                pass
            finally:
                conn.close()

    def serve(self, conn):
        conn.settimeout(5)
        req = b""
        while b"\r\n\r\n" not in req:
            chunk = conn.recv(4096)
            if not chunk:
                return
            req += chunk
        lines = req.decode("latin-1").split("\r\n")
        self.paths.append(lines[0].split(" ")[1])
        key = next(l.split(":", 1)[1].strip() for l in lines
                   if l.lower().startswith("sec-websocket-key:"))
        accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()
        conn.sendall(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                      "Connection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n" % accept).encode())
        opcode, payload = read_frame(conn)
        if opcode == 1:
            self.subscribes.append(payload.decode())
        # Feed a directory message and one order, then hold the connection
        # open. krn's metrics report counts what its ITCH adapter applied.
        send_text(conn, json.dumps({"type": "stock_directory", "stock": "NEXO",
                                    "stockLocate": 1, "timestamp": 1}))
        send_text(conn, json.dumps({"type": "add_order", "stock": "NEXO", "stockLocate": 1,
                                    "orderRef": 1, "side": "B", "shares": 100,
                                    "price": "10.0000", "timestamp": 2}))
        while not self.stop:
            try:
                if not conn.recv(4096):
                    return
            except socket.timeout:
                continue

    def close(self):
        self.stop = True
        self.sock.close()


def run_server(server, conf_text, env_extra, wait_for):
    """Boot krn_server; poll until wait_for() or timeout; return (log, rc)."""
    ws_port, feed_port = free_port(), free_port()
    with tempfile.TemporaryDirectory() as workdir:
        conf = os.path.join(workdir, "krn.conf")
        with open(conf, "w") as fh:
            fh.write("threadPoolSize=2\n" + (conf_text if "metricsEnabled" in conf_text
                                             else "metricsEnabled=false\n" + conf_text))
        env = dict(os.environ)
        for key in ("FORUM_URL", "FORUM_TENANT_ID", "FORUM_AGENT_TOKEN",
                    "KRN_FEED_URL", "KRN_FEED_SYMBOLS"):
            env.pop(key, None)
        env.update(env_extra)
        logpath = os.path.join(workdir, "server.log")
        with open(logpath, "w+b") as log:
            proc = subprocess.Popen([server, str(ws_port), conf, str(feed_port)],
                                    stdout=log, stderr=subprocess.STDOUT,
                                    cwd=workdir, env=env)
            try:
                deadline = time.time() + BOOT_TIMEOUT_S
                while time.time() < deadline and proc.poll() is None:
                    log.flush()
                    with open(logpath, "rb") as r:
                        if wait_for(r.read().decode("utf-8", "replace")):
                            break
                    time.sleep(0.2)
                time.sleep(0.5)  # let a would-be dial happen, for the negative case
                rc = proc.poll()
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=10)
            log.flush()
            log.seek(0)
            return log.read().decode("utf-8", "replace"), rc


def main():
    if len(sys.argv) != 2:
        print("usage: feed_url_env_test.py <krn_server>", file=sys.stderr)
        return 2
    server = sys.argv[1]
    problems = []

    # --- env: only KRN_FEED_URL / KRN_FEED_SYMBOLS name the feed ---------------
    feed = FakeFeed()
    url = "ws://127.0.0.1:%d%s" % (feed.port, FEED_PATH)
    try:
        log, rc = run_server(server, "metricsEnabled=true\nmetricsIntervalSec=1\n",
                             {"KRN_FEED_URL": url, "KRN_FEED_SYMBOLS": "NEXO, VALT"},
                             lambda out: "feed_ws.add_order=" in out)
        deadline = time.time() + 5
        while not feed.subscribes and time.time() < deadline:
            time.sleep(0.1)
    finally:
        feed.close()
    print("--- env case (url=%s) ---\n%s" % (url, log))
    if rc is not None:
        problems.append("env: server exited early (rc=%s)" % rc)
    if FEED_PATH not in feed.paths:
        problems.append("env: KRN_FEED_URL was never dialed (paths seen: %r)" % feed.paths)
    if not feed.subscribes:
        problems.append("env: no subscribe frame arrived from krn_server")
    else:
        try:
            sub = json.loads(feed.subscribes[0])
        except ValueError:
            sub = None
        if not sub or sorted(sub.get("symbols", [])) != ["NEXO", "VALT"]:
            problems.append("env: subscribe frame does not carry KRN_FEED_SYMBOLS: %r"
                            % feed.subscribes[0])
    if "feed_ws.add_order=" not in log:
        problems.append("env: krn never applied the add_order the feed sent "
                        "(no feed_ws.add_order in its metrics report)")
    if "config.feed_from_env" not in log:
        problems.append("env: no config.feed_from_env log line")
    if "config.no_feed_source" in log:
        problems.append("env: config.no_feed_source logged although a feed is set")

    # --- explicit: the config's ingress wins and the env is reported ignored ---
    feed = FakeFeed()
    url = "ws://127.0.0.1:%d%s" % (feed.port, FEED_PATH)
    try:
        log, rc = run_server(server,
                             "ingress.0.kind=market.feedserver\ningress.0.port=%d\n" % free_port(),
                             {"KRN_FEED_URL": url},
                             lambda out: "listening" in out.lower())
    finally:
        feed.close()
    print("--- explicit case ---\n%s" % log)
    if rc is not None:
        problems.append("explicit: server exited early (rc=%s)" % rc)
    if feed.paths:
        problems.append("explicit: KRN_FEED_URL was dialed despite explicit ingress")
    if "config.env_ignored" not in log:
        problems.append("explicit: no config.env_ignored warning")

    # --- none: no feed anywhere is said out loud --------------------------------
    log, rc = run_server(server, "", {}, lambda out: "config.no_feed_source" in out)
    print("--- none case ---\n%s" % log)
    if rc is not None:
        problems.append("none: server exited early (rc=%s)" % rc)
    if "config.no_feed_source" not in log:
        problems.append("none: no config.no_feed_source warning")

    for problem in problems:
        print("FAIL: %s" % problem, file=sys.stderr)
    print("PASS" if not problems else "FAILED")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
