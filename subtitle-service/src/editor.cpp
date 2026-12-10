// editor.cpp — the editing desk (independent process).
//
// Reads a command script on stdin and replays one identical trajectory in
// both acceptance rounds. Every WRITE carries exactly one batch (32 ops in
// the sustained-load phase); each 4 KiB payload is produced by a seeded
// xorshift so the stream is deterministic and incompressible. The same
// generator drives the in-memory reference board, which is dumped as the
// expected full-board state for verification.
//
// Script commands (one per line):
//   PUTBATCH n [len]     n replacements, 4 KiB default, rotating slots
//   DEMO                 mixed batch: puts + one withdrawal
//   CHECKPOINT path      dump reference board in terminal-DUMP format
//   LAT path             write per-batch latency csv + summary
//   QUIT
#include "common.h"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <signal.h>

namespace sub {

struct Editor {
    uint16_t port;
    uint64_t seed;
    Conn c;
    uint64_t next_seq = 1;
    std::vector<std::string> board{MAX_ITEMS};
    std::vector<int64_t> lat_ms;

    void ensure_conn() {
        if (c.fd >= 0) return;
        for (;;) {
            int fd = tcp_connect(port);
            if (fd >= 0) { c = Conn(fd); return; }
            sleep_ms(50);
        }
    }
    // Send one batch; retries are safe: service accepts already-applied
    // sequence numbers idempotently and rejects out-of-order gaps loudly.
    bool send_batch(Batch b) {
        b.seq = next_seq;
        std::string frame = b.encode();
        std::string hdr = "WRITE BATCH " + std::to_string(next_seq) +
                          " LEN " + std::to_string(frame.size());
        int64_t t0 = now_ms();
        for (int attempt = 0; attempt < 50; ++attempt) {
            ensure_conn();
            if (c.put_line(hdr) && c.put_bytes(frame.data(), frame.size())) {
                std::string reply;
                if (c.get_line(reply) && reply.rfind("OK", 0) == 0) {
                    lat_ms.push_back(now_ms() - t0);
                    for (const Op &op : b.ops) board[op.id] = op.value;
                    ++next_seq;
                    return true;
                }
                logf("EDITOR", "retry %d: %s", attempt, reply.c_str());
                c.close();
            } else {
                c.close();
            }
            sleep_ms(50);
        }
        return false;
    }

    void put_batch(uint32_t n, uint32_t vlen) {
        Batch b;
        uint64_t bid = next_seq;
        for (uint32_t k = 0; k < n; ++k) {
            uint32_t id = (uint32_t)((bid * 7 + k) % MAX_ITEMS);
            Op op; op.id = id; op.value.resize(vlen);
            Rng r(seed ^ (bid * 1000003ULL) ^ (k * 7919ULL) ^
                  0x51EDULL);
            r.fill(&op.value[0], vlen);
            b.ops.push_back(std::move(op));
        }
        if (!send_batch(std::move(b))) {
            logf("EDITOR", "FATAL write failed at batch %llu",
                 (unsigned long long)next_seq);
            _exit(1);
        }
    }

    void demo_batch() {
        Batch b;
        // Mixed batch proving replacement + withdrawal on one trajectory.
        for (uint32_t k = 500; k < 508; ++k) {
            Op op; op.id = k; op.value = "demo-line-" + std::to_string(k);
            b.ops.push_back(std::move(op));
        }
        Op del; del.id = 503; del.value.clear(); // withdraw this slot
        b.ops.push_back(std::move(del));
        if (!send_batch(std::move(b))) _exit(1);
    }

    void checkpoint(const std::string &path) {
        std::string s = "CURSOR " + std::to_string(next_seq - 1) +
                        " HASH " + board_hash(board) +
                        " APPLIED " + std::to_string(next_seq - 1) +
                        " SWITCHES 0 PENDING 0\n";
        for (uint32_t id = 0; id < MAX_ITEMS; ++id) {
            if (board[id].empty()) continue;
            s += "ITEM " + std::to_string(id) +
                 " LEN " + std::to_string(board[id].size()) +
                 " HASH " + sha256_hex(board[id]) + "\n";
        }
        s += "END\n";
        write_file_atomic(path, s);
        logf("EDITOR", "checkpoint -> %s hash=%s", path.c_str(),
             board_hash(board).c_str());
    }
    void write_latency(const std::string &path) {
        std::string csv = "batch,latency_ms\n";
        for (size_t i = 0; i < lat_ms.size(); ++i)
            csv += std::to_string(i + 1) + "," +
                   std::to_string(lat_ms[i]) + "\n";
        write_file_atomic(path, csv);
        auto v = lat_ms;
        std::sort(v.begin(), v.end());
        auto pct = [&](double p) {
            return v.empty() ? 0 : v[(size_t)(p * (v.size() - 1))];
        };
        int64_t over = 0, sum = 0, mx = 0;
        for (int64_t x : v) { sum += x; mx = std::max(mx, x);
                              if (x > 1000) ++over; }
        logf("EDITOR",
             "latency n=%zu p50=%lld p99=%lld max=%lld avg=%lld over1s=%lld",
             v.size(), (long long)pct(.5), (long long)pct(.99),
             (long long)mx, v.empty() ? 0 : (long long)(sum / v.size()),
             (long long)over);
    }
};

} // namespace sub

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    sub::Editor e;
    e.port = 0; e.seed = 0xC0FFEE;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) e.port = (uint16_t)atoi(argv[++i]);
        if (a == "--seed" && i + 1 < argc) e.seed = strtoull(argv[++i], 0, 0);
    }
    if (!e.port) {
        fprintf(stderr, "usage: editor --port P [--seed S]\n");
        return 2;
    }
    std::string line;
    while (std::getline(std::cin, line)) {
        auto h = sub::tokenize(line);
        if (h.empty()) continue;
        if (h[0] == "PUTBATCH") {
            uint32_t n = h.size() > 1 ? (uint32_t)atoi(h[1].c_str()) : 32;
            uint32_t len = h.size() > 2 ? (uint32_t)atoi(h[2].c_str()) : 4096;
            e.put_batch(n, len);
        } else if (h[0] == "DEMO") {
            e.demo_batch();
        } else if (h[0] == "CHECKPOINT" && h.size() > 1) {
            e.checkpoint(h[1]);
        } else if (h[0] == "LAT" && h.size() > 1) {
            e.write_latency(h[1]);
        } else if (h[0] == "QUIT") {
            break;
        }
    }
    return 0;
}
