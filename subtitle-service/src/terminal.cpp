// terminal.cpp — a prompter terminal (independent process).
//
// One worker thread long-polls the service in publication order, applies
// batches to a local board and confirms each batch. On rebuild it enters
// snapshot mode: the old board stays visible until the full snapshot is
// downloaded, then the board switches atomically to the labelled batch and
// subsequent batches continue in order.
//
// A tiny control TCP port lets the harness drive/inspect it:
//   STATE | DUMP | DUMP_AT_SWITCH | STOP | RESUME | EVENTS | EXIT
//
// While STOPped the data connection stays open (still "online") but issues
// no polls, so the service's last_poll_age_ms grows — exactly the
// observable signature the watchdog looks for.
#include "common.h"
#include <condition_variable>
#include <fstream>
#include <signal.h>
#include <thread>

namespace sub {

struct Terminal {
    uint32_t id;
    uint16_t svc_port, ctrl_port;
    int snap_pace_ms = 0;          // per-64KiB download pacing delay
    int read_delay_ms = 0;         // pause between poll cycles (slow reader)
    uint64_t poll_max = 16ull << 20; // bytes requested per POLL
    std::string events_path;

    std::mutex mu;
    std::condition_variable switch_cv;
    std::vector<std::string> board{MAX_ITEMS};
    uint64_t cursor = NO_BATCH;
    uint64_t applied = 0;          // number of applied batches this run
    uint64_t switch_count = 0;
    bool pending = false;          // snapshot mode
    uint64_t snap_seq = NO_BATCH;
    std::atomic<bool> stopped{false};
    std::atomic<bool> running{true};
    std::ofstream evlog;

    void event(const std::string &s) {
        if (evlog.is_open()) { evlog << s << "\n"; evlog.flush(); }
        logf(("T" + std::to_string(id)).c_str(), "%s", s.c_str());
    }

    Conn connect_forever() {
        for (;;) {
            int fd = tcp_connect(svc_port);
            if (fd >= 0) return Conn(fd);
            sleep_ms(50);
        }
    }

    // ------------------------------------------------ snapshot download
    void download_snapshot(Conn &c, uint64_t seq, uint32_t len) {
        event("SWITCH_BEGIN snap=" + std::to_string(seq) +
              " old_hash=" + board_hash(board));
        std::string frame; frame.resize(len);
        size_t got = 0;
        char chunk[1 << 16];
        // Chunked, optionally paced read: old board remains displayed.
        while (got < len) {
            size_t want = std::min<size_t>(sizeof(chunk), len - got);
            if (!c.get_bytes(chunk, want))
                throw std::runtime_error("snapshot read failed");
            frame.replace(got, want, chunk, want);
            got += want;
            if (snap_pace_ms > 0) sleep_ms(snap_pace_ms);
        }
        Snapshot snap;
        if (!Snapshot::decode(frame, snap))
            throw std::runtime_error("snapshot corrupt");
        std::vector<std::string> nb(MAX_ITEMS);
        for (const Op &op : snap.items) nb[op.id] = op.value;
        // Atomic switch: one pointer swap under the lock.
        {
            std::lock_guard<std::mutex> lk(mu);
            board.swap(nb);
            cursor = seq;
            pending = false;
            ++switch_count;
        }
        // Freeze the exact board shown at the switch moment, before any
        // later batch can touch it; this is the evidence that the new board
        // accurately corresponds to the snapshot's labelled batch.
        {
            std::lock_guard<std::mutex> lk(mu);
            std::string frozen = dump_locked();
            write_file_atomic(events_path + ".switchdump", frozen);
        }
        event("SWITCH_DONE snap=" + std::to_string(seq) +
              " new_hash=" + board_hash(board));
        switch_cv.notify_all();
    }

    // ------------------------------------------------ main data loop
    void worker() {
        Conn c = connect_forever();
        event("CONNECTED");
        bool was_stopped = false;
        while (running) {
            if (stopped.load()) {
                if (!was_stopped) {
                    // Drop any in-flight POLL without holding mu so the
                    // control thread can always flip us back to running.
                    c.close();
                    was_stopped = true;
                }
                sleep_ms(30);
                continue;
            }
            if (was_stopped) {
                // Fresh, protocol-clean connection on resume.
                c = connect_forever();
                was_stopped = false;
                event("RECONNECTED after resume");
                continue;
            }
            if (pending) {
                if (!c.put_line("SNAP TERM " + std::to_string(id))) {
                    c.close(); c = connect_forever(); continue;
                }
                std::string line;
                if (!c.get_line(line)) { c.close(); c = connect_forever(); continue; }
                auto h = tokenize(line);
                if (h.size() >= 2 && h[0] == "OK" && h[1] == "SNAP") {
                    uint64_t seq = 0, len = 0;
                    hdr_get_u64(h, "SNAP", seq);
                    hdr_get_u64(h, "LEN", len);
                    try { download_snapshot(c, seq, (uint32_t)len); }
                    catch (const std::exception &e) {
                        event(std::string("ERROR ") + e.what());
                        sleep_ms(100);
                    }
                } else if (line.find("ERROR NO_SNAPSHOT") != std::string::npos ||
                           line.find("ERROR NOT_PENDING") != std::string::npos) {
                    sleep_ms(30);
                } else {
                    sleep_ms(30);
                }
                continue;
            }

            if (!c.put_line("POLL TERM " + std::to_string(id) +
                            " CURSOR " + std::to_string(cursor) +
                            " MAX " + std::to_string(poll_max))) {
                c.close(); c = connect_forever(); continue;
            }
            std::string line;
            if (!c.get_line(line)) { c.close(); c = connect_forever(); continue; }
            auto h = tokenize(line);
            if (h.empty() || h[0] != "OK") { sleep_ms(30); continue; }

            if (h[1] == "REBUILD_PENDING" || h[1] == "SNAP_READY") {
                uint64_t s = 0; hdr_get_u64(h, "SNAP", s);
                std::lock_guard<std::mutex> lk(mu);
                pending = true; snap_seq = s;
                event("REBUILD_ENTER snap=" + std::to_string(s) +
                      " old_cursor=" + std::to_string(cursor));
                continue;
            }
            if (h[1] != "TIP") { sleep_ms(20); continue; }

            uint64_t n = 0, len = 0;
            hdr_get_u64(h, "N", n);
            hdr_get_u64(h, "LEN", len);
            std::string body;
            if (len) {
                body.resize((size_t)len);
                if (!c.get_bytes(&body[0], (size_t)len)) {
                    c.close(); c = connect_forever(); continue;
                }
            }
            size_t o = 0; uint64_t last = cursor;
            bool frame_error = false;
            std::unique_lock<std::mutex> lk(mu);
            for (uint64_t i = 0; i < n; ++i) {
                Batch b;
                if (!Batch::decode(body, o, b)) {
                    event("ERROR bad batch frame, resyncing");
                    frame_error = true; break;
                }
                // Idempotent: a batch the service re-sends because its ACK
                // was in flight is skipped, not treated as an ordering error.
                if (b.seq <= cursor) {
                    last = std::max(last, b.seq);
                    continue;
                }
                if (b.seq != last + 1) {
                    // A true hole in publication order: resync from cursor.
                    event("ERROR SEQ_GAP expected=" +
                          std::to_string(last + 1) +
                          " got=" + std::to_string(b.seq) +
                          " resyncing");
                    frame_error = true; break;
                }
                for (const Op &op : b.ops) board[op.id] = op.value;
                last = b.seq;
                ++applied;
                event("APPLIED seq=" + std::to_string(b.seq) +
                      " nops=" + std::to_string(b.ops.size()));
            }
            if (frame_error) {
                // Never ACK a partial/misaligned frame; drop the connection
                // and re-poll from the still-persisted cursor.
                lk.unlock();
                c.close(); c = connect_forever();
                continue;
            }
            if (last != cursor) {
                cursor = last;
                if (!c.put_line("ACK TERM " + std::to_string(id) +
                                " CURSOR " + std::to_string(cursor))) {
                    lk.unlock();
                    c.close(); c = connect_forever(); continue;
                }
                // Synchronous acknowledgement: do not start another POLL
                // until the service has durably recorded this cursor.
                std::string ack_reply;
                if (!c.get_line(ack_reply) ||
                    ack_reply.rfind("OK", 0) != 0) {
                    lk.unlock();
                    c.close(); c = connect_forever(); continue;
                }
                lk.unlock();
                if (read_delay_ms > 0) sleep_ms(read_delay_ms);
                continue;
            }
            lk.unlock();
            if (read_delay_ms > 0) sleep_ms(read_delay_ms);
        }
        c.close();
        event("EXIT");
    }

    // ------------------------------------------------ control port
    std::string dump_locked() {
        std::string s = "CURSOR " + std::to_string(cursor) +
                        " HASH " + board_hash(board) +
                        " APPLIED " + std::to_string(applied) +
                        " SWITCHES " + std::to_string(switch_count) +
                        " PENDING " + (pending ? "1" : "0");
        for (uint32_t id = 0; id < MAX_ITEMS; ++id) {
            if (board[id].empty()) continue;
            s += "\nITEM " + std::to_string(id) +
                 " LEN " + std::to_string(board[id].size()) +
                 " HASH " + sha256_hex(board[id]);
        }
        return s + "\nEND\n";
    }
    void ctrl_client(int fd) {
        Conn c(fd);
        std::string line;
        while (c.get_line(line)) {
            auto h = tokenize(line);
            if (h.empty()) break;
            if (h[0] == "STATE") {
                std::lock_guard<std::mutex> lk(mu);
                c.put_line("OK ID " + std::to_string(id) +
                           " CURSOR " + std::to_string(cursor) +
                           " PENDING " + (pending ? "1" : "0") +
                           " STOPPED " + (stopped.load() ? "1" : "0") +
                           " APPLIED " + std::to_string(applied) +
                           " SWITCHES " + std::to_string(switch_count) +
                           " HASH " + board_hash(board));
            } else if (h[0] == "DUMP") {
                std::lock_guard<std::mutex> lk(mu);
                std::string dump = dump_locked();
                c.put_line("OK LEN " + std::to_string(dump.size()));
                c.put_bytes(dump.data(), dump.size());
            } else if (h[0] == "DUMP_AT_SWITCH") {
                std::unique_lock<std::mutex> lk(mu);
                uint64_t seen = switch_count;
                if (seen == 0)
                    switch_cv.wait_for(lk, std::chrono::seconds(30),
                                       [&] { return switch_count > seen; });
                std::string dump = dump_locked();
                c.put_line("OK LEN " + std::to_string(dump.size()));
                c.put_bytes(dump.data(), dump.size());
            } else if (h[0] == "STOP") {
                if (!stopped.exchange(true)) event("STOP");
                c.put_line("OK STOPPED");
            } else if (h[0] == "RESUME") {
                if (stopped.exchange(false)) event("RESUME");
                c.put_line("OK RESUMED");
            } else if (h[0] == "EVENTS") {
                std::string data;
                read_file(events_path, data);
                c.put_line("OK LEN " + std::to_string(data.size()));
                c.put_bytes(data.data(), data.size());
            } else if (h[0] == "EXIT") {
                c.put_line("OK BYE");
                c.close();
                _exit(0);
            } else {
                c.put_line("ERROR UNKNOWN");
            }
        }
        c.close();
    }
    void ctrl_loop() {
        int lfd = tcp_listen(ctrl_port);
        if (lfd < 0) { perror("ctrl listen"); _exit(1); }
        while (running.load()) {
            int fd = accept(lfd, nullptr, nullptr);
            if (fd < 0) continue;
            std::thread(&Terminal::ctrl_client, this, fd).detach();
        }
    }
};

} // namespace sub

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    sub::Terminal t;
    std::string arg;
    for (int i = 1; i < argc; ++i) {
        arg = argv[i];
        if (arg == "--id" && i + 1 < argc) t.id = (uint32_t)atoi(argv[++i]);
        else if (arg == "--port" && i + 1 < argc)
            t.svc_port = (uint16_t)atoi(argv[++i]);
        else if (arg == "--ctrl" && i + 1 < argc)
            t.ctrl_port = (uint16_t)atoi(argv[++i]);
        else if (arg == "--snap-pace" && i + 1 < argc)
            t.snap_pace_ms = atoi(argv[++i]);
        else if (arg == "--read-delay" && i + 1 < argc)
            t.read_delay_ms = atoi(argv[++i]);
        else if (arg == "--poll-max" && i + 1 < argc)
            t.poll_max = strtoull(argv[++i], nullptr, 10);
        else if (arg == "--events" && i + 1 < argc)
            t.events_path = argv[++i];
    }
    if (!t.id || !t.svc_port || !t.ctrl_port) {
        fprintf(stderr,
                "usage: terminal --id T --port P --ctrl C "
                "[--snap-pace MS] [--read-delay MS] [--poll-max B] "
                "[--events PATH]\n");
        return 2;
    }
    t.evlog.open(t.events_path, std::ios::out | std::ios::trunc);
    std::thread(&sub::Terminal::worker, &t).detach();
    t.ctrl_loop();
    return 0;
}
