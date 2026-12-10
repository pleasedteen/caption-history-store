// proxy.cpp — latency / fault-injecting TCP line proxy for acceptance runs.
//
// The task's two receiving lines each have a 120 ms round-trip time.  On a
// loopback box RTT is ~0, so the acceptance harness inserts one proxy hop per
// line and configures a fixed one-way propagation delay (--delay-ms 60).
//
// Usage:
//   lineproxy --listen L --upstream-port U [--delay-ms D] [--ctrl C]
//
// For every connection accepted on L the proxy opens one connection to
// 127.0.0.1:U and relays both directions through a *propagation* delay pipe:
// a chunk read from a source is released to its destination D ms after it was
// read.  Timing is stamped per chunk at read time, so a request/response
// exchange pays ~2D (the line RTT) while a multi-MiB response is not delayed
// once per 64 KiB chunk.
//
// Control port (one text line per request, like the other local tools):
//   PING    -> PONG
//   STATUS  -> OK PROXY ...
//   FREEZE  -> stop forwarding every direction (data stays queued; both TCP
//              legs stay open): models "the connection is still up but the
//              line has stopped delivering"
//   THAW    -> resume forwarding
//
// Zero external dependencies: POSIX + C++17 only.
#include "common.h"
#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <signal.h>
#include <thread>

namespace sub {

struct DelayPipe {
    int src = -1, dst = -1;
    int delay_ms = 0;
    std::atomic<bool> *frozen = nullptr;
    std::atomic<uint64_t> *bytes = nullptr;

    struct Item { std::string data; int64_t due_ms; };
    std::mutex qm;
    std::condition_variable qcv;
    std::deque<Item> q;
    bool reader_done = false;

    void reader_loop() {
        char buf[1 << 16];
        for (;;) {
            ssize_t n = ::read(src, buf, sizeof(buf));
            if (n > 0) {
                Item it;
                it.data.assign(buf, (size_t)n);
                it.due_ms = now_ms() + delay_ms;
                {
                    std::lock_guard<std::mutex> lk(qm);
                    q.push_back(std::move(it));
                }
                qcv.notify_one();
                if (bytes) bytes->fetch_add((uint64_t)n);
            } else {
                {
                    std::lock_guard<std::mutex> lk(qm);
                    reader_done = true;
                }
                qcv.notify_all();
                break;
            }
        }
    }

    void writer_loop() {
        for (;;) {
            Item it;
            {
                std::unique_lock<std::mutex> lk(qm);
                qcv.wait(lk, [&] { return reader_done || !q.empty(); });
                if (q.empty()) {
                    if (reader_done) return;
                    continue;
                }
                for (;;) {
                    int64_t wait = q.front().due_ms - now_ms();
                    if (wait > 0) qcv.wait_for(lk, std::chrono::milliseconds(wait));
                    if (frozen && frozen->load()) {
                        // Hold the head item (and everything behind it) while
                        // the line is frozen; poll so THAW is noticed even if
                        // no notification arrives.
                        qcv.wait_for(lk, std::chrono::milliseconds(20));
                        continue;
                    }
                    if (q.front().due_ms > now_ms()) continue;
                    break;
                }
                it = std::move(q.front());
                q.pop_front();
            }
            if (!write_full(dst, it.data.data(), it.data.size())) return;
        }
    }
};

struct Proxy {
    uint16_t listen_port = 0;
    uint16_t upstream_port = 0;
    int delay_ms = 60;
    uint16_t ctrl_port = 0;
    std::atomic<bool> frozen{false};
    std::atomic<uint64_t> conns_active{0};
    std::atomic<uint64_t> conns_total{0};
    std::atomic<uint64_t> bytes_c2u{0};
    std::atomic<uint64_t> bytes_u2c{0};

    void relay_connection(int cfd) {
        int ufd = tcp_connect(upstream_port);
        if (ufd < 0) { ::close(cfd); return; }
        conns_active.fetch_add(1);
        conns_total.fetch_add(1);
        logf("PROXY", "line conn cfd=%d -> 127.0.0.1:%u delay=%dms "
                      "(rtt~%dms)", cfd, upstream_port, delay_ms, 2 * delay_ms);

        DelayPipe a2u;
        a2u.src = cfd; a2u.dst = ufd; a2u.delay_ms = delay_ms;
        a2u.frozen = &frozen; a2u.bytes = &bytes_c2u;
        DelayPipe u2a;
        u2a.src = ufd; u2a.dst = cfd; u2a.delay_ms = delay_ms;
        u2a.frozen = &frozen; u2a.bytes = &bytes_u2c;

        std::thread ra(&DelayPipe::reader_loop, &a2u);
        std::thread wa(&DelayPipe::writer_loop, &a2u);
        std::thread ru(&DelayPipe::reader_loop, &u2a);
        std::thread wu(&DelayPipe::writer_loop, &u2a);

        // A reader ends only on EOF/error of its source; wait for both so a
        // half-open teardown shuts the other leg down and releases writers.
        ra.join();
        ru.join();
        ::shutdown(cfd, SHUT_RDWR);
        ::shutdown(ufd, SHUT_RDWR);
        wa.join();
        wu.join();
        ::close(cfd);
        ::close(ufd);
        conns_active.fetch_sub(1);
        logf("PROXY", "line conn cfd=%d closed", cfd);
    }

    void line_accept_loop() {
        int lfd = tcp_listen(listen_port);
        if (lfd < 0) { logf("PROXY", "listen %u failed", listen_port); _exit(1); }
        logf("PROXY", "line listening on 127.0.0.1:%u -> upstream %u",
             listen_port, upstream_port);
        for (;;) {
            sockaddr_in pa{}; socklen_t pl = sizeof(pa);
            int fd = ::accept(lfd, (sockaddr *)&pa, &pl);
            if (fd < 0) continue;
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            std::thread(&Proxy::relay_connection, this, fd).detach();
        }
    }

    void ctrl_client(int fd) {
        Conn c(fd);
        std::string line;
        while (c.get_line(line)) {
            auto h = tokenize(line);
            if (h.empty()) break;
            if (h[0] == "PING") {
                c.put_line("PONG");
            } else if (h[0] == "STATUS") {
                c.put_line("OK PROXY LISTEN " + std::to_string(listen_port) +
                           " UPSTREAM " + std::to_string(upstream_port) +
                           " DELAY_MS " + std::to_string(delay_ms) +
                           " RTT_MS " + std::to_string(2 * delay_ms) +
                           " FROZEN " + (frozen.load() ? "1" : "0") +
                           " CONNS_ACTIVE " + std::to_string(conns_active.load()) +
                           " CONNS_TOTAL " + std::to_string(conns_total.load()) +
                           " BYTES_C2U " + std::to_string(bytes_c2u.load()) +
                           " BYTES_U2C " + std::to_string(bytes_u2c.load()));
            } else if (h[0] == "FREEZE") {
                frozen.store(true);
                logf("PROXY", "LINE FROZEN on listen %u (forwarding halted, "
                              "legs kept open)", listen_port);
                c.put_line("OK FROZEN LISTEN " + std::to_string(listen_port));
            } else if (h[0] == "THAW") {
                frozen.store(false);
                logf("PROXY", "LINE THAWED on listen %u", listen_port);
                c.put_line("OK THAWED LISTEN " + std::to_string(listen_port));
            } else {
                c.put_line("ERROR UNKNOWN_CMD");
            }
        }
        c.close();
    }

    void ctrl_accept_loop() {
        if (!ctrl_port) return;
        int lfd = tcp_listen(ctrl_port);
        if (lfd < 0) { logf("PROXY", "ctrl listen %u failed", ctrl_port); _exit(1); }
        logf("PROXY", "ctrl listening on 127.0.0.1:%u", ctrl_port);
        for (;;) {
            sockaddr_in pa{}; socklen_t pl = sizeof(pa);
            int fd = ::accept(lfd, (sockaddr *)&pa, &pl);
            if (fd < 0) continue;
            std::thread(&Proxy::ctrl_client, this, fd).detach();
        }
    }

    int run() {
        if (!listen_port || !upstream_port) {
            fprintf(stderr,
                    "usage: lineproxy --listen L --upstream-port U "
                    "[--delay-ms D] [--ctrl C]\n");
            return 2;
        }
        std::thread(&Proxy::ctrl_accept_loop, this).detach();
        line_accept_loop();
        return 0;
    }
};

} // namespace sub

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    sub::Proxy p;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--listen" && i + 1 < argc)
            p.listen_port = (uint16_t)atoi(argv[++i]);
        else if (a == "--upstream-port" && i + 1 < argc)
            p.upstream_port = (uint16_t)atoi(argv[++i]);
        else if (a == "--delay-ms" && i + 1 < argc)
            p.delay_ms = atoi(argv[++i]);
        else if (a == "--ctrl" && i + 1 < argc)
            p.ctrl_port = (uint16_t)atoi(argv[++i]);
    }
    return p.run();
}
