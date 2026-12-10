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
    uint16_t backup_port = 0;      // optional backup receiving line endpoint
    int snap_pace_ms = 0;          // per-64KiB download pacing delay
    std::string events_path;

    std::mutex mu;
    std::condition_variable switch_cv;   // snapshot switch (existing evidence)
    std::mutex line_mu;
    std::condition_variable line_cv;     // data-line handoff completion
    std::vector<std::string> board{MAX_ITEMS};
    uint64_t cursor = NO_BATCH;
    uint64_t applied = 0;          // number of applied batches this run
    uint64_t switch_count = 0;
    uint64_t line_switch_count = 0;
    bool pending = false;          // snapshot mode
    uint64_t snap_seq = NO_BATCH;
    std::atomic<bool> stopped{false};
    std::atomic<bool> stalled{false};  // ctrl STALL: keep conn, stop polling
    std::atomic<bool> running{true};
    // Data-line handoff state. 0=primary, 1=backup. want_line is the requested
    // line; active_line is what the worker currently has an open data conn on.
    std::atomic<int> want_line{0};
    std::atomic<int> active_line{0};
    std::atomic<bool> switch_inflight{false}; // a requested handoff not yet landed
    std::atomic<int> data_fd{-1};      // worker's current data socket fd
    std::atomic<int64_t> backup_beat_ms{0};
    std::atomic<uint64_t> backup_beats{0};
    std::ofstream evlog;
    std::mutex ev_mu;   // serializes evlog writes across worker/backup/ctrl threads

    static const char *line_name(int l) { return l == 1 ? "backup" : "primary"; }

    uint64_t cursor_now() {
        std::lock_guard<std::mutex> lk(mu);
        return cursor;
    }

    void event(const std::string &s) {
        // The worker, the backup standby thread and the control thread all
        // emit events; serialize the file append so lines never interleave.
        {
            std::lock_guard<std::mutex> lk(ev_mu);
            if (evlog.is_open()) { evlog << s << "\n"; evlog.flush(); }
        }
        logf(("T" + std::to_string(id)).c_str(), "%s", s.c_str());
    }

    Conn connect_forever(uint16_t port) {
        for (;;) {
            int fd = tcp_connect(port);
            if (fd >= 0) return Conn(fd);
            sleep_ms(50);
        }
    }
    Conn connect_forever() { return connect_forever(svc_port); }

    // Request a data-line swap.  The actual board/cursor loop owns the socket
    // and performs the handoff, so all board mutation stays on the worker.
    // Shutting the current fd down forcibly unblocks a worker stuck in a read
    // on a line that is alive at TCP level but no longer delivers.  Repeated
    // directives for the same pending swap are coalesced so a late heartbeat
    // cannot shut down the freshly opened target socket.
    void request_switch(int line, const std::string &source) {
        if (line != 0 && line != 1) line = 1;
        if (active_line.load() == line && want_line.load() == line) {
            event("SWITCH no-op line=" + std::string(line_name(line)) +
                  " source=" + source);
            return;
        }
        bool expected = false;
        if (!switch_inflight.compare_exchange_strong(expected, true)) {
            event("SWITCH coalesced target=" + std::string(line_name(line)) +
                  " source=" + source + " (handoff already pending)");
            return;
        }
        uint64_t cur = cursor_now();
        want_line.store(line);
        event("SWITCH_REQUESTED target=" + std::string(line_name(line)) +
              " source=" + source + " cursor=" + std::to_string(cur));
        int fd = data_fd.load();
        if (fd >= 0) ::shutdown(fd, SHUT_RDWR);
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
        event("WORKER_START id=" + std::to_string(id) +
              " primary=" + std::to_string(svc_port) +
              " backup=" + std::to_string(backup_port));
        Conn c;
        bool have = false;
        bool was_stopped = false;
        while (running) {
            // ---- explicit STOP via control port: close the data conn ----
            if (stopped.load()) {
                if (have) { c.close(); have = false; data_fd.store(-1); }
                if (!was_stopped) { event("STOP data connection closed"); }
                was_stopped = true;
                sleep_ms(30);
                continue;
            }
            if (was_stopped) {
                was_stopped = false;
                event("RESUME");
            }

            int target = want_line.load();
            if (target == LINE_BACKUP && !backup_port) {
                // No backup endpoint configured: refuse to leave the primary.
                want_line.store(LINE_PRIMARY);
                target = LINE_PRIMARY;
            }
            // ---- STALL: process and sockets stay up, but no polling ----
            if (stalled.load() && target == active_line.load() && have) {
                sleep_ms(30);
                continue;
            }

            // ---- central connection ownership / line handoff ----
            if (!have || target != active_line.load()) {
                bool changing = have && target != active_line.load();
                if (have) { c.close(); have = false; data_fd.store(-1); }
                uint16_t port = (target == LINE_BACKUP) ? backup_port : svc_port;
                c = connect_forever(port);
                have = true;
                data_fd.store(c.fd);
                int old = active_line.exchange(target);
                if (changing || old != target) {
                    ++line_switch_count;
                    event(std::string(target == LINE_BACKUP
                                          ? "LINE_SWITCH_DONE line=backup"
                                          : "LINE_SWITCH_DONE line=primary") +
                          " port=" + std::to_string(port) +
                          " cursor=" + std::to_string(cursor_now()));
                } else {
                    event("CONNECTED line=" + std::string(line_name(target)) +
                          " port=" + std::to_string(port));
                }
                // The worker now owns a live connection on the target line;
                // any coalesced switch request is complete.
                switch_inflight.store(false);
                { std::lock_guard<std::mutex> lk(line_mu); }
                line_cv.notify_all();
                continue;  // poll immediately on the fresh connection
            }

            if (pending) {
                if (!c.put_line("SNAP TERM " + std::to_string(id))) {
                    c.close(); have = false; data_fd.store(-1); continue;
                }
                std::string line;
                if (!c.get_line(line)) {
                    c.close(); have = false; data_fd.store(-1); continue;
                }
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
                            " CURSOR " + std::to_string(cursor_now()) +
                            " MAX " + std::to_string(16ull << 20))) {
                c.close(); have = false; data_fd.store(-1); continue;
            }
            std::string line;
            if (!c.get_line(line)) {
                c.close(); have = false; data_fd.store(-1); continue;
            }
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
                    c.close(); have = false; data_fd.store(-1); continue;
                }
            }
            size_t o = 0;
            uint64_t start_cursor = cursor_now();
            uint64_t last = start_cursor;
            bool frame_error = false;
            {
                // Apply under the board lock; release it BEFORE the synchronous
                // ACK round trip so control/DUMP/switch observers never wait on
                // a high-RTT line.
                std::lock_guard<std::mutex> lk(mu);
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
                          " nops=" + std::to_string(b.ops.size()) +
                          " line=" + line_name(active_line.load()));
                }
                if (!frame_error && last != cursor) cursor = last;
            }
            if (frame_error) {
                // Never ACK a partial/misaligned frame; drop the connection
                // and re-poll from the still-persisted cursor.
                c.close(); have = false; data_fd.store(-1);
                continue;
            }
            // ACK only when this poll advanced the local cursor; the ACK is
            // synchronous on the active data line so the service durably
            // records the position before the next poll.
            if (last > start_cursor) {
                if (!c.put_line("ACK TERM " + std::to_string(id) +
                                " CURSOR " + std::to_string(last))) {
                    c.close(); have = false; data_fd.store(-1); continue;
                }
                std::string ack_reply;
                if (!c.get_line(ack_reply) ||
                    ack_reply.rfind("OK", 0) != 0) {
                    c.close(); have = false; data_fd.store(-1); continue;
                }
            }
        }
        if (have) c.close();
        event("EXIT");
    }

    // ------------------------------------------------ backup standby line
    // Owns a separate long-lived connection to the backup endpoint.  It only
    // exchanges tiny BACKUP HELLO/OK frames: no subtitle body ever flows on
    // the standby line.  The SWITCH flag carried by a reply is the public
    // service-side approval of a per-terminal line swap; the worker performs
    // the actual data-plane handoff.
    void backup_loop() {
        if (!backup_port) return;
        Conn hc = connect_forever(backup_port);
        event("BACKUP_STANDBY connected port=" + std::to_string(backup_port) +
              " (control-only, no subtitle bodies)");
        while (running.load()) {
            if (!hc.put_line("BACKUP HELLO TERM " + std::to_string(id) +
                             " CURSOR " + std::to_string(cursor_now()))) {
                hc.close();
                hc = connect_forever(backup_port);
                continue;
            }
            std::string line;
            if (!hc.get_line(line)) {
                hc.close();
                hc = connect_forever(backup_port);
                continue;
            }
            auto h = tokenize(line);
            if (h.size() >= 2 && h[0] == "OK" && h[1] == "BACKUP") {
                backup_beat_ms.store(now_ms());
                backup_beats.fetch_add(1);
                uint64_t sw = 0;
                hdr_get_u64(h, "SWITCH", sw);
                if (sw != 0 && active_line.load() != LINE_BACKUP)
                    request_switch(LINE_BACKUP, "service-backup-directive");
            } else {
                sleep_ms(50);
            }
            sleep_ms(80);
        }
        hc.close();
        event("BACKUP_LOOP_EXIT");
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
                int64_t beat_age = backup_beat_ms.load()
                                       ? now_ms() - backup_beat_ms.load() : -1;
                c.put_line("OK ID " + std::to_string(id) +
                           " CURSOR " + std::to_string(cursor) +
                           " PENDING " + (pending ? "1" : "0") +
                           " STOPPED " + (stopped.load() ? "1" : "0") +
                           " STALLED " + (stalled.load() ? "1" : "0") +
                           " LINE " + line_name(active_line.load()) +
                           " WANT " + line_name(want_line.load()) +
                           " LINE_SWITCHES " +
                           std::to_string(line_switch_count) +
                           " BACKUP_PORT " + std::to_string(backup_port) +
                           " BACKUP_BEAT_AGE_MS " +
                           std::to_string(beat_age) +
                           " BACKUP_BEATS " +
                           std::to_string(backup_beats.load()) +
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
            } else if (h[0] == "STALL") {
                // Online but stop reading: the data socket is deliberately
                // left open (unlike STOP, which closes it).
                if (!stalled.exchange(true)) event("STALL");
                c.put_line("OK STALLED");
            } else if (h[0] == "UNSTALL") {
                if (stalled.exchange(false)) event("UNSTALL");
                c.put_line("OK UNSTALLED");
            } else if (h[0] == "SWITCH_LINE" || h[0] == "SWITCH") {
                int target = 1;  // default: backup
                if (h.size() >= 2 && h[1] == "primary") target = 0;
                else if (h.size() >= 2 && h[1] == "backup") target = 1;
                request_switch(target, "ctrl");
                bool landed = false;
                {
                    std::unique_lock<std::mutex> lk(line_mu);
                    landed = line_cv.wait_for(
                        lk, std::chrono::seconds(5),
                        [&] { return active_line.load() == target; });
                }
                uint64_t cur = cursor_now();
                c.put_line(std::string("OK SWITCHED LINE ") +
                           line_name(target) + " CURSOR " +
                           std::to_string(cur) +
                           (landed ? " LANDED 1" : " LANDED 0"));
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
        else if (arg == "--backup-port" && i + 1 < argc)
            t.backup_port = (uint16_t)atoi(argv[++i]);
        else if (arg == "--ctrl" && i + 1 < argc)
            t.ctrl_port = (uint16_t)atoi(argv[++i]);
        else if (arg == "--snap-pace" && i + 1 < argc)
            t.snap_pace_ms = atoi(argv[++i]);
        else if (arg == "--events" && i + 1 < argc)
            t.events_path = argv[++i];
    }
    if (!t.id || !t.svc_port || !t.ctrl_port) {
        fprintf(stderr,
                "usage: terminal --id T --port P --ctrl C "
                "[--backup-port B] [--snap-pace MS] [--events PATH]\n");
        return 2;
    }
    t.evlog.open(t.events_path, std::ios::out | std::ios::trunc);
    std::thread(&sub::Terminal::worker, &t).detach();
    if (t.backup_port)
        std::thread(&sub::Terminal::backup_loop, &t).detach();
    t.ctrl_loop();
    return 0;
}
