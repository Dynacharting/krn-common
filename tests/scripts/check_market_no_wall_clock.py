#!/usr/bin/env python3
"""ENC-1767 / chart fill SPEC D-f: the market plugin reads no wall clock.

Gate: no source under connectors/market/src or connectors/market/include names
a clock, a timed wait, a timer, a timer expiry, a timer's clock_type or a
now() call, except the call sites in ALLOWLIST below, each pinned by its file
and its exact code line. Any new clock use anywhere in those trees trips the
gate, including another copy of an allowlisted line (each listed line is
allowed exactly as many times as it is listed). An allowlist line that no
longer occurs as often as listed also fails, so the list cannot rot.

Comments and string literals (raw strings included) are stripped first, so
prose that explains the rule does not trip it; code does. The matcher follows
krn's tools/check_no_wall_clock.py (ENC-1761), plus `steadyNs` (the helper
the ticket's grep named) and the indirect forms an adversarial review used to
slip past a name-only match: a clock alias (Clk::now()), a timer's
clock_type, and timer expiries.

Exit 0 pass, 1 violation (or a stale allowlist entry), 2 could not run (no
sources found: a gate that scans nothing must not pass). `--selftest` runs the
matcher and the allowlist logic against inputs that must and must not trip,
and needs no source tree.

Usage: check_market_no_wall_clock.py <repo-root>
       check_market_no_wall_clock.py --selftest
"""
import os
import re
import sys

SCAN_DIRS = ("connectors/market/src", "connectors/market/include")
EXTS = (".cpp", ".hpp", ".h", ".cc")

# Each entry is ONE call site: a file, the exact stripped code lines that make
# it up (every one must still be present), and why it is allowed. Never a
# directory and never a pattern.
ALLOWLIST = [
    {
        "file": "connectors/market/src/server/FeedServer.cpp",
        "lines": [
            "#include <boost/asio/steady_timer.hpp>",
            "idleTimer_.expires_after(IDLE_TIMEOUT);",
            "boost::asio::steady_timer idleTimer_;",
        ],
        "why": "FeedSession's idle timeout closes a silent TCP feed connection. "
               "Transport liveness, not data: no value is computed from it "
               "(ENC-1767 manager ruling (b)).",
    },
    # The WebSocket feed client's transport timers. Same class as the
    # FeedServer idle timeout under ruling (b): connection liveness, never a
    # data value. Found by the ENC-1767 review once the gate scanned include/
    # and timer expiries; listed per call site, like (b).
    {
        "file": "connectors/market/src/ws/WsFeedClient.cpp",
        "lines": [
            # TLS connect and TLS handshake (two sites), plain connect.
            "beast::get_lowest_layer(*wss_).expires_after(std::chrono::seconds(30));",
            "beast::get_lowest_layer(*wss_).expires_after(std::chrono::seconds(30));",
            "beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(30));",
        ],
        "why": "30 s connect/handshake timeouts on the feed socket. Transport "
               "liveness, not data (ruling (b) applied per site).",
    },
    {
        "file": "connectors/market/src/ws/WsFeedClient.cpp",
        "lines": ["reconnectTimer_.expires_after(delay);"],
        "why": "Reconnect backoff after a failed connect (ENC-1669). Transport "
               "liveness, not data (ruling (b) applied per site).",
    },
    {
        "file": "connectors/market/include/krn/market/WsFeedClient.hpp",
        "lines": ["boost::asio::steady_timer reconnectTimer_;"],
        "why": "The reconnect backoff timer's declaration (see WsFeedClient.cpp).",
    },
    {
        "file": "connectors/market/src/feed/ItchAdapter.cpp",
        "lines": [
            "std::chrono::system_clock::now().time_since_epoch()).count());",
        ],
        "why": "DEFERRED, not accepted: the ITCH session-date anchor (ITCH times "
               "are ns since midnight). Its data-driven replacement belongs to "
               "ENC-1817 and its timestamp question (ENC-1767 manager ruling (a)). "
               "Remove this entry when ENC-1817 lands.",
    },
]

FORBIDDEN = [
    (re.compile(r"\bsystem_clock\b"), "std::chrono::system_clock"),
    (re.compile(r"\bsteady_clock\b"), "std::chrono::steady_clock"),
    (re.compile(r"\bhigh_resolution_clock\b"), "std::chrono::high_resolution_clock"),
    (re.compile(r"\butc_clock\b|\btai_clock\b|\bgps_clock\b|\bfile_clock\b"), "a std::chrono clock"),
    (re.compile(r"\bsteadyNs\b"), "the steadyNs helper"),
    # A clock reached without naming one: an alias (Clk::now()), a timer's
    # clock_type, or arming / reading any timer.
    (re.compile(r"\bnow\s*\("), "a now() call"),
    (re.compile(r"\bclock_type\b"), "a timer's clock_type"),
    (re.compile(r"\bexpires_(after|at|from_now)\s*\(|\bexpiry\s*\("), "a timer expiry"),
    (re.compile(r"\bwait_for\s*\("), "a timed wait (wait_for)"),
    (re.compile(r"\bwait_until\s*\("), "a timed wait (wait_until)"),
    (re.compile(r"\btry_lock_for\s*\(|\btry_lock_until\s*\("), "a timed lock"),
    (re.compile(r"\bsleep_for\s*\(|\bsleep_until\s*\("), "a sleep"),
    (re.compile(r"\b(steady|system|deadline|high_resolution|basic_waitable|basic_deadline)_timer\b"), "an asio timer"),
    (re.compile(r"\b(microsec|second)_clock\b|\bposix_time\s*::\s*\w*clock"), "a boost clock"),
    (re.compile(r"\bclock_gettime\s*\(|\bgettimeofday\s*\(|\btimespec_get\s*\("), "a C clock call"),
    (re.compile(r"(?:^|[^\w.>:]|\bstd::|(?:^|[^\w])::)time\s*\(\s*(nullptr|NULL|0|&\w+)?\s*\)"), "a C clock call (time)"),
    (re.compile(r"(?:^|[^\w.>:]|\bstd::|(?:^|[^\w])::)clock\s*\(\s*\)"), "a C clock call (clock)"),
]

_STRIP = re.compile(
    r'//[^\n]*'
    r'|/\*.*?\*/'
    r'|\b(?:u8|u|U|L)?R"([^()\\ \t\n]{0,16})\(.*?\)\1"'   # raw string literal
    r'|"(?:\\.|[^"\\\n])*"'
    r"|(?<![0-9A-Fa-f])'(?:\\.|[^'\\\n])'",
    re.S)

_INCLUDE = re.compile(r'^\s*#\s*include\b.*$', re.M)


def strip(src):
    # #include lines are kept verbatim (a quoted include is still code), then
    # comments and literals go. Newlines are kept so line numbers stay right.
    keep = {}

    def hold(m):
        keep[len(keep)] = m.group(0)
        return "@@INCLUDE%d@@" % (len(keep) - 1)

    held = _INCLUDE.sub(hold, src)
    out = _STRIP.sub(lambda m: "\n" * m.group(0).count("\n"), held)
    return re.sub(r"@@INCLUDE(\d+)@@", lambda m: keep[int(m.group(1))], out)


def violations(src):
    out = []
    for n, line in enumerate(strip(src).split("\n"), 1):
        for rx, what in FORBIDDEN:
            if rx.search(line):
                out.append((n, what, line.strip()))
                break
    return out


def judge(found, allowlist):
    """found: {relpath: [(n, what, line)]}. Returns (violations, stale)."""
    bad, stale = [], []
    # Each listed line is allowed exactly as many times as it is listed.
    budget = {}
    for e in allowlist:
        for l in e["lines"]:
            budget[(e["file"], l)] = budget.get((e["file"], l), 0) + 1
    left = dict(budget)
    for rel, vs in sorted(found.items()):
        for n, what, line in vs:
            key = (rel, line)
            if left.get(key, 0) > 0:
                left[key] -= 1
                continue
            bad.append((rel, n, what, line))   # new use, or one copy too many
    for (rel, line), n in sorted(left.items()):
        if n > 0:
            stale.append((rel, line))          # listed more often than it occurs
    return bad, stale


def selftest():
    must = [
        "auto t = std::chrono::system_clock::now();",
        "auto t = std::chrono::steady_clock::now();",
        "uint64_t n = steadyNs();",
        "cv.wait_for(lk, period, pred);",
        "std::this_thread::sleep_for(1ms);",
        "boost::asio::steady_timer t(ioc);",
        "#include <boost/asio/steady_timer.hpp>",
        "auto t = std::time(nullptr);",
        # The review's bypasses (ENC-1767): an alias, a timer's clock, a timer
        # expiry, and a clock hidden between two raw strings.
        "auto t = probe::Clk::now();",
        "auto t = decltype(FeedSession::idleTimer_)::clock_type{};",
        "t_.expires_after(delay);",
        "t_.expires_at(when); auto e = t_.expiry();",
        'auto a = R"x(")x"; auto t = std::chrono::steady_clock::now(); auto b = "";',
    ]
    mustnot = [
        'auto s = R"x(steady_clock::now() in a raw string)x";',
        "TopOfBook t = mgr.tobNow(sym); auto k = known(x);",
        "// the system_clock used to drive this; steady_timer was here",
        "/* steady_clock */ int x = 0;",
        'log("wait_until( is gone");',
        "uint64_t tsNs = ev.tsNs; x.time(); constexpr long k = 1'000'000;",
        '#include "krn/flow/SweepOperator.hpp"',
    ]
    ok = True
    for s in must:
        if not violations(s):
            print("SELFTEST FAIL: not caught: " + s)
            ok = False
    for s in mustnot:
        if violations(s):
            print("SELFTEST FAIL: false positive: " + s + " -> " + str(violations(s)))
            ok = False

    allow = [{"file": "a.cpp", "lines": ["boost::asio::steady_timer t_;"], "why": "t"}]
    v = lambda src: violations(src)
    # The allowlisted site alone passes.
    bad, stale = judge({"a.cpp": v("boost::asio::steady_timer t_;")}, allow)
    if bad or stale:
        print("SELFTEST FAIL: allowlisted site rejected: %s %s" % (bad, stale)); ok = False
    # A second, identical use in the same file trips it.
    bad, _ = judge({"a.cpp": v("boost::asio::steady_timer t_;\nboost::asio::steady_timer t_;")}, allow)
    if len(bad) != 1:
        print("SELFTEST FAIL: duplicate of an allowlisted line not caught"); ok = False
    # A new use beside it, or in another file, trips it.
    bad, _ = judge({"a.cpp": v("boost::asio::steady_timer t_;\nauto n = std::chrono::steady_clock::now();"),
                    "b.cpp": v("auto n = std::chrono::system_clock::now();")}, allow)
    if len(bad) != 2:
        print("SELFTEST FAIL: new uses not caught: %s" % bad); ok = False
    # A stale entry (the site is gone) fails.
    _, stale = judge({}, allow)
    if stale != [("a.cpp", "boost::asio::steady_timer t_;")]:
        print("SELFTEST FAIL: stale allowlist entry not reported"); ok = False
    # A line listed twice is allowed twice, and its third copy trips.
    allow2 = [{"file": "a.cpp", "lines": ["t_.expires_after(d);", "t_.expires_after(d);"], "why": "t"}]
    bad, stale = judge({"a.cpp": v("t_.expires_after(d);\nt_.expires_after(d);")}, allow2)
    if bad or stale:
        print("SELFTEST FAIL: a line listed twice rejected: %s %s" % (bad, stale)); ok = False
    bad, _ = judge({"a.cpp": v("t_.expires_after(d);\nt_.expires_after(d);\nt_.expires_after(d);")}, allow2)
    if len(bad) != 1:
        print("SELFTEST FAIL: a third copy of a twice-listed line not caught"); ok = False
    _, stale = judge({"a.cpp": v("t_.expires_after(d);")}, allow2)
    if stale != [("a.cpp", "t_.expires_after(d);")]:
        print("SELFTEST FAIL: a line listed twice but present once not reported stale"); ok = False

    print("selftest: " + ("ok" if ok else "FAILED"))
    return 0 if ok else 1


def main(argv):
    if len(argv) == 2 and argv[1] == "--selftest":
        return selftest()
    if len(argv) != 2:
        print(__doc__)
        return 2
    root = argv[1]
    found, scanned = {}, 0
    for d in SCAN_DIRS:
        p = os.path.join(root, d)
        if not os.path.isdir(p):
            print("check_market_no_wall_clock: missing directory " + p)
            return 2
        for dirpath, _, names in os.walk(p):
            for name in sorted(names):
                if not name.endswith(EXTS):
                    continue
                f = os.path.join(dirpath, name)
                scanned += 1
                with open(f, encoding="utf-8") as fh:
                    vs = violations(fh.read())
                if vs:
                    found[os.path.relpath(f, root).replace(os.sep, "/")] = vs
    if scanned == 0:
        print("check_market_no_wall_clock: scanned nothing under " + root)
        return 2
    bad, stale = judge(found, ALLOWLIST)
    for rel, n, what, line in bad:
        print("%s:%d: %s: %s" % (rel, n, what, line))
    for rel, line in stale:
        print("%s: stale allowlist entry, line not found: %s" % (rel, line))
    if bad or stale:
        print("check_market_no_wall_clock: %d violation(s), %d stale entr(y/ies) in %d files "
              "(chart fill SPEC D-f: no wall clock)" % (len(bad), len(stale), scanned))
        return 1
    print("check_market_no_wall_clock: ok, %d sources scanned, %d allowlisted site(s)"
          % (scanned, len(ALLOWLIST)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
