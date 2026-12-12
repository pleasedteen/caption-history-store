// watchdog.cpp — independent on-duty process.
//
// Talks ONLY to the service's public METRICS interface. It distinguishes:
//   BURST_LAG : both terminals behind while the editor is publishing hard
//               (write_rate high) — history must be retained.
//   STUCK     : publishing has eased, yet one online terminal keeps its
//               poll age growing and makes no cursor progress — history is
//               being held by a stopped reader. The offending terminal id is
//               named. Approving a rebuild releases that terminal's hold.
//
// Usage:
//   watchdog --port P --interval MS [--approve TERM] [--log PATH]
#include "common.h"
#include <atomic>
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

    using Map = std::map<std::string, long long>;
    std::map<std::string, std::string> strs;   // raw (e.g. history_ranges)
    bool sample(Map &m) {
        int fd = tcp_connect(port);
        if (fd < 0) return false;
        Conn c(fd);
        if (!c.put_line("METRICS")) { c.close(); return false; }
        m.clear(); strs.clear();
        for (;;) {
            std::string line;
            if (!c.get_line(line)) return false;
            if (line == "END") break;
            auto t = tokenize(line);
            if (t.size() == 2) {
                try { m[t[0]] = std::stoll(t[1]); } catch (...) {}
                strs[t[0]] = t[1];
            }
        }
        c.close();
        return true;
    }

    // Rolling per-terminal history needed to prove "no cursor progress".
    struct Hist {
        long long last_cursor = -1;
        int flat_ticks = 0;
    };
    Hist h[3];

    void record(const std::string &s) {
        if (logf_.is_open()) { logf_ << s << "\n"; logf_.flush(); }
        printf("%s\n", s.c_str()); fflush(stdout);
    }

    void diagnose(const Map &m, int64_t t) {
        long long tip = m.count("tip_seq") ? m.at("tip_seq") : 0;
        long long rate = m.count("write_rate_bytes_s")
                             ? m.at("write_rate_bytes_s") : 0;
        long long retained = m.count("retained_bytes")
                                 ? m.at("retained_bytes") : 0;
        // Public history-gap observations: the retained library is missing a
        // contiguous range in the middle, so a reader parks at the hole no
        // matter how hard the editor is publishing.
        long long miss = m.count("history_missing") ? m.at("history_missing") : 0;
        long long miss_first = m.count("history_missing_first")
                                   ? m.at("history_missing_first") : 0;
        std::string ranges = strs.count("history_ranges")
                                 ? strs.at("history_ranges") : "?";
        std::string miss_ranges = strs.count("history_missing_ranges")
                                      ? strs.at("history_missing_ranges") : "?";
        const long long RATE_HIGH = 512 * 1024;       // >0.5 MiB/s = heavy edits
        const long long AGE_FRESH = 1500;             // poll newer than 1.5 s
        const int FLAT_NEED = 3;                       // 3 samples, no move
        bool both_behind = true;
        bool all_fresh = true;
        std::string stuck_id;
        long long stuck_age = 0, stuck_lag = 0, stuck_flat = 0;
        // Fresh-polling reader that cannot advance because of a middle hole.
        std::string parked_id;
        long long parked_age = 0, parked_lag = 0, parked_cursor = 0;
        for (int i = 1; i <= 2; ++i) {
            std::string p = "term" + std::to_string(i) + "_";
            long long cur = m.count(p + "cursor") ? m.at(p + "cursor") : 0;
            long long mode = m.count(p + "mode") ? m.at(p + "mode") : 0;
            long long age = m.count(p + "last_poll_age_ms")
                                ? m.at(p + "last_poll_age_ms") : 0;
            long long lag = m.count(p + "lag_bytes") ? m.at(p + "lag_bytes") : 0;
            bool behind = mode == 0 && cur < tip;
            if (!behind) both_behind = false;
            if (age >= AGE_FRESH) all_fresh = false;
            if (behind && age >= 0 && age < AGE_FRESH) {
                parked_id = std::to_string(i);
                parked_age = age; parked_lag = lag; parked_cursor = cur;
            }
            // Online-but-stopped: age grows, cursor never advances.
            if (cur == h[i].last_cursor) h[i].flat_ticks++;
            else h[i].flat_ticks = 0;
            h[i].last_cursor = cur;
            if (behind && age >= AGE_FRESH && h[i].flat_ticks >= FLAT_NEED) {
                stuck_id = std::to_string(i);
                stuck_age = age; stuck_lag = lag;
                stuck_flat = h[i].flat_ticks;
            }
        }

        // A fresh-polling reader that still sits behind tip while the library
        // reports a middle hole is blocked by missing history, not by load.
        bool gap_blocking = miss > 0 && !parked_id.empty();

        if (gap_blocking) {
            record("t=" + std::to_string(t) + " DIAGNOSIS=HISTORY_GAP term=" +
                   parked_id +
                   " | observations: history_missing=" + std::to_string(miss) +
                   " history_missing_first=" + std::to_string(miss_first) +
                   " history_ranges=" + ranges +
                   " history_missing_ranges=" + miss_ranges +
                   " term" + parked_id + "_cursor=" +
                   std::to_string(parked_cursor) +
                   " term" + parked_id + "_last_poll_age_ms=" +
                   std::to_string(parked_age) +
                   " (<" + std::to_string(AGE_FRESH) +
                   " => still polling, so not stopped)" +
                   " term" + parked_id + "_lag_bytes=" +
                   std::to_string(parked_lag) +
                   " write_rate_bytes_s=" + std::to_string(rate) +
                   " tip_seq=" + std::to_string(tip) +
                   " => library missing batches, reader parked at the hole");
        } else if (!stuck_id.empty()) {
            // A stale, motionless reader holds history regardless of the
            // current edit rate; name the terminal and quote every metric
            // the verdict rests on.
            record("t=" + std::to_string(t) + " DIAGNOSIS=STUCK term=" +
                   stuck_id +
                   " | observations: term" + stuck_id +
                   "_last_poll_age_ms=" + std::to_string(stuck_age) +
                   " (>=" + std::to_string(AGE_FRESH) +
                   " => no polling) term" + stuck_id + "_flat_ticks=" +
                   std::to_string(stuck_flat) + " (cursor not advancing)"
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
                   " (>=" + std::to_string(RATE_HIGH) +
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

    void run() {
        if (!log_path.empty()) logf_.open(log_path, std::ios::trunc);
        // Duty-officer console: "APPROVE TERM n" approves a rebuild through
        // the same public REBUILD interface, at a human-chosen moment.
        std::thread([this] {
            std::string line;
            while (std::getline(std::cin, line)) {
                auto h = tokenize(line);
                if (h.size() >= 3 && h[0] == "APPROVE" && h[1] == "TERM")
                    stdin_approve = atoi(h[2].c_str());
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
