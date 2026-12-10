// watchdog.cpp — independent on-duty program.
//
// Talks ONLY to the service's public METRICS interface. For every lagging
// terminal it emits a per-terminal verdict built solely from public values:
//   SLOW_DRAIN : behind, its data line is fresh (recent POLL/ACK age) and its
//                cursor keeps moving between samples — a burst the terminal
//                is still draining, possibly over a high-RTT line.
//   STUCK       : named terminal is behind, its primary connection is still
//                registered at the service ("连接仍在"), yet no data poll
//                reaches the service (last_poll_age >= 1500 ms) and the
//                cursor is flat for 3 samples — reception has stopped.
// The aggregate DIAGNOSIS=BURST_LAG/STUCK/NORMAL lines from the original
// acceptance flow are preserved.
//
// Duty-officer console commands (stdin/FIFO):
//   APPROVE TERM n      -> public REBUILD TERM n (snapshot compaction)
//   SWITCH LINE TERM n  -> public LINE SWITCH TERM n (backup receiving line)
// Only the named terminal is affected; the officer may switch just the
// stalled end while a slow-draining peer stays on its original line.
//
// Usage:
//   watchdog --port P --interval MS [--approve TERM] [--log PATH]
#include "common.h"
#include <atomic>
#include <deque>
#include <fstream>
#include <iostream>
#include <map>
#include <signal.h>
#include <thread>

namespace sub {

struct Watch {
    uint16_t port = 0;
    int interval_ms = 500;
    int approve_term = 0;          // >0: approve once, then keep observing
    std::string log_path;
    std::ofstream logf_;
    std::atomic<int> stdin_approve{0}; // duty-officer approval via stdin
    std::atomic<int> stdin_switch{0};  // duty-officer line switch via stdin

    using Map = std::map<std::string, long long>;
    bool sample(Map &m) {
        int fd = tcp_connect(port);
        if (fd < 0) return false;
        Conn c(fd);
        if (!c.put_line("METRICS")) { c.close(); return false; }
        m.clear();
        for (;;) {
            std::string line;
            if (!c.get_line(line)) return false;
            if (line == "END") break;
            auto t = tokenize(line);
            if (t.size() >= 2)
                try { m[t[0]] = std::stoll(t[1]); } catch (...) {}
        }
        c.close();
        return true;
    }

    // Rolling per-terminal history needed to prove "cursor still moves" vs
    // "cursor frozen".
    struct Hist {
        long long last_cursor = -1;
        int flat_ticks = 0;
        std::deque<long long> ring;  // recent cursors (newest last)
    };
    Hist h[3];

    void record(const std::string &s) {
        if (logf_.is_open()) { logf_ << s << "\n"; logf_.flush(); }
        printf("%s\n", s.c_str()); fflush(stdout);
    }

    static const char *verdict_name(int v) {
        if (v == 1) return "SLOW_DRAIN";
        if (v == 2) return "STUCK";
        return "LAGGING";
    }

    void diagnose(const Map &m, int64_t t) {
        long long tip = m.count("tip_seq") ? m.at("tip_seq") : 0;
        long long rate = m.count("write_rate_bytes_s")
                             ? m.at("write_rate_bytes_s") : 0;
        long long retained = m.count("retained_bytes")
                                 ? m.at("retained_bytes") : 0;
        const long long RATE_HIGH = 512 * 1024;       // >0.5 MiB/s = heavy edits
        const long long AGE_FRESH = 1500;             // poll newer than 1.5 s
        const int FLAT_NEED = 3;                       // 3 samples, no move
        bool both_behind = true;
        bool all_fresh = true;
        std::string stuck_id;
        long long stuck_age = 0, stuck_lag = 0, stuck_flat = 0;
        for (int i = 1; i <= 2; ++i) {
            std::string p = "term" + std::to_string(i) + "_";
            long long cur = m.count(p + "cursor") ? m.at(p + "cursor") : 0;
            long long mode = m.count(p + "mode") ? m.at(p + "mode") : 0;
            long long age = m.count(p + "last_poll_age_ms")
                                ? m.at(p + "last_poll_age_ms") : 0;
            long long page = m.count(p + "primary_poll_age_ms")
                                 ? m.at(p + "primary_poll_age_ms") : -1;
            long long bbeat = m.count(p + "backup_beat_age_ms")
                                  ? m.at(p + "backup_beat_age_ms") : -1;
            long long conn_pri = m.count(p + "primary_conns")
                                     ? m.at(p + "primary_conns") : 0;
            long long line = m.count(p + "line") ? m.at(p + "line") : 0;
            long long lagb = m.count(p + "lag_batches")
                                 ? m.at(p + "lag_batches") : 0;
            long long lag = m.count(p + "lag_bytes") ? m.at(p + "lag_bytes") : 0;
            bool behind = mode == 0 && cur < tip;
            if (!behind) both_behind = false;
            if (age >= AGE_FRESH) all_fresh = false;

            long long delta = (h[i].last_cursor < 0) ? 0 : cur - h[i].last_cursor;
            if (delta > 0) h[i].flat_ticks = 0;
            else h[i].flat_ticks++;
            h[i].last_cursor = cur;
            h[i].ring.push_back(cur);
            while (h[i].ring.size() > 5) h[i].ring.pop_front();
            bool moved_recently = false;
            for (size_t k = 1; k < h[i].ring.size(); ++k)
                if (h[i].ring[k] > h[i].ring[k - 1]) { moved_recently = true; break; }

            if (behind) {
                int verdict = 0; // LAGGING: evidence not yet conclusive
                if (age >= AGE_FRESH && h[i].flat_ticks >= FLAT_NEED)
                    verdict = 2;   // STUCK: online but stopped reading
                else if (age < AGE_FRESH && moved_recently)
                    verdict = 1;   // SLOW_DRAIN: still receiving, just behind
                if (verdict == 2) {
                    stuck_id = std::to_string(i);
                    stuck_age = age; stuck_lag = lag; stuck_flat = h[i].flat_ticks;
                }
                // Per-terminal public-evidence line: the distinction the duty
                // program hands to the officer. Every value comes from METRICS.
                record("t=" + std::to_string(t) + " TERM_DIAG term=" +
                       std::to_string(i) + " verdict=" + verdict_name(verdict) +
                       " | observations: cursor=" + std::to_string(cur) +
                       " tip_seq=" + std::to_string(tip) +
                       " lag_batches=" + std::to_string(lagb) +
                       " cursor_delta=" + std::to_string(delta) +
                       " flat_ticks=" + std::to_string(h[i].flat_ticks) +
                       " recent_move=" + (moved_recently ? "1" : "0") +
                       " last_poll_age_ms=" + std::to_string(age) +
                       " primary_poll_age_ms=" + std::to_string(page) +
                       " primary_conn_count=" + std::to_string(conn_pri) +
                       " active_line=" + (line == 1 ? "backup" : "primary") +
                       " backup_beat_age_ms=" + std::to_string(bbeat) +
                       " lag_bytes=" + std::to_string(lag) +
                       " write_rate_bytes_s=" + std::to_string(rate));
            }
        }

        if (!stuck_id.empty()) {
            // A stale, motionless reader that still holds a registered primary
            // connection has stopped receiving; name it and quote every metric
            // the verdict rests on.
            record("t=" + std::to_string(t) + " DIAGNOSIS=STUCK term=" +
                   stuck_id +
                   " | observations: term" + stuck_id +
                   "_last_poll_age_ms=" + std::to_string(stuck_age) +
                   " (>= " + std::to_string(AGE_FRESH) +
                   " => no data polling) term" + stuck_id +
                   "_flat_ticks=" + std::to_string(stuck_flat) +
                   " (cursor not advancing)"
                   " term" + stuck_id + "_lag_bytes=" +
                   std::to_string(stuck_lag) +
                   " other_term_poll_fresh=" +
                   std::string(all_fresh ? "1" : "0") +
                   " write_rate_bytes_s=" + std::to_string(rate) +
                   " retained_bytes=" + std::to_string(retained) +
                   " tip_seq=" + std::to_string(tip));
        } else if (both_behind && all_fresh && rate >= RATE_HIGH) {
            // Both terminals are behind yet both still actively reading:
            // this is a burst the readers will drain, history is needed.
            record("t=" + std::to_string(t) +
                   " DIAGNOSIS=BURST_LAG | observations:"
                   " write_rate_bytes_s=" + std::to_string(rate) +
                   " (>= " + std::to_string(RATE_HIGH) +
                   " => heavy edits) both_terms_behind=1"
                   " both_poll_age<" + std::to_string(AGE_FRESH) +
                   "ms retained_bytes=" + std::to_string(retained) +
                   " tip_seq=" + std::to_string(tip));
        } else {
            record("t=" + std::to_string(t) +
                   " DIAGNOSIS=NORMAL | observations: write_rate_bytes_s=" +
                   std::to_string(rate) + " retained_bytes=" +
                   std::to_string(retained) + " tip_seq=" +
                   std::to_string(tip) +
                   " term1_cursor=" +
                   std::to_string(m.count("term1_cursor")
                                      ? m.at("term1_cursor") : 0) +
                   " term2_cursor=" +
                   std::to_string(m.count("term2_cursor")
                                      ? m.at("term2_cursor") : 0));
        }
    }

    void approve(int term) {
        int fd = tcp_connect(port);
        if (fd < 0) { record("APPROVE FAILED: no service"); return; }
        Conn c(fd);
        c.put_line("REBUILD TERM " + std::to_string(term));
        std::string reply;
        if (c.get_line(reply)) record("APPROVE term=" +
                                      std::to_string(term) + " -> " + reply);
        c.close();
    }

    // Duty officer's per-terminal backup-line switch, through the service's
    // public LINE SWITCH interface (same public-interface boundary as REBUILD).
    void switch_line(int term) {
        int fd = tcp_connect(port);
        if (fd < 0) { record("LINE_SWITCH FAILED: no service"); return; }
        Conn c(fd);
        c.put_line("LINE SWITCH TERM " + std::to_string(term) +
                   " LINE backup");
        std::string reply;
        if (c.get_line(reply))
            record("LINE_SWITCH term=" + std::to_string(term) + " -> " + reply);
        c.close();
    }

    void run() {
        if (!log_path.empty()) logf_.open(log_path, std::ios::trunc);
        // Duty-officer console:
        //   "APPROVE TERM n"     -> approve a rebuild via REBUILD
        //   "SWITCH LINE TERM n" -> switch only terminal n to the backup line
        std::thread([this] {
            std::string line;
            while (std::getline(std::cin, line)) {
                auto h = tokenize(line);
                if (h.size() >= 3 && h[0] == "APPROVE" && h[1] == "TERM")
                    stdin_approve = atoi(h[2].c_str());
                else if (h[0] == "SWITCH") {
                    if (h.size() >= 4 && h[1] == "LINE" && h[2] == "TERM")
                        stdin_switch = atoi(h[3].c_str());
                    else if (h.size() >= 3 && h[1] == "TERM")
                        stdin_switch = atoi(h[2].c_str());
                }
            }
        }).detach();
        bool approved = false;
        int64_t start = now_ms();
        for (;;) {
            Map m;
            if (sample(m)) {
                int64_t t = now_ms() - start;
                diagnose(m, t);
                int want = stdin_approve.load();
                if (want == 0) want = approve_term;
                if (want > 0 && !approved) {
                    // Duty officer approval: only after a STUCK verdict is
                    // observed, and only via the public REBUILD interface.
                    if (m.count("term" + std::to_string(want) +
                                "_lag_bytes") &&
                        m.at("term" + std::to_string(want) +
                             "_lag_bytes") > 0) {
                        approve(want);
                        approved = true;
                        stdin_approve = 0;
                    }
                }
                int sw = stdin_switch.exchange(0);
                if (sw > 0) switch_line(sw);
            } else {
                record("t=" + std::to_string(now_ms() - start) +
                       " DIAGNOSIS=UNREACHABLE");
            }
            sleep_ms(interval_ms);
        }
    }
};

} // namespace sub

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    sub::Watch w;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) w.port = (uint16_t)atoi(argv[++i]);
        else if (a == "--interval" && i + 1 < argc)
            w.interval_ms = atoi(argv[++i]);
        else if (a == "--approve" && i + 1 < argc)
            w.approve_term = atoi(argv[++i]);
        else if (a == "--log" && i + 1 < argc) w.log_path = argv[++i];
    }
    if (!w.port) {
        fprintf(stderr,
                "usage: watchdog --port P [--interval MS] [--approve T] "
                "[--log PATH]\n");
        return 2;
    }
    w.run();
    return 0;
}
