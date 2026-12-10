// service.cpp — the subtitle storage service (single persistent process).
//
// Custom line-framed TCP protocol on one port (loopback):
//   request header : one text line, tokens separated by spaces, '\n' ended
//   request body   : binary, length given by LEN in the header
//   response header: one text line starting OK / ERROR
//   response body  : binary frames (BAT/SNAP), length given in the header
//
// Commands:
//   WRITE BATCH <b> LEN <n>            body: n*Batch frame (b first batch id)
//   POLL TERM <t> CURSOR <c> MAX <m>
//       OK TIP <t> [BAT N <k> LEN <n>]  (body: k Batch frames)
//       OK REBUILD_PENDING SNAP <s>
//   ACK TERM <t> CURSOR <c>
//   SNAP TERM <t>
//       OK SNAP <seq> LEN <n>           (body: Snapshot frame)
//   REBUILD TERM <t>
//       OK ARMED SNAP <seq>
//   METRICS                            text-only key/value block, END line
//   STATE                              text-only state summary
//
// Persistence layout under <dir>:
//   wal.log     u32 magic | repeated u32 len + Batch frame
//   snap.bin    u32 magic | u64 seq | Snapshot frame
//   cursors/t<id>  u32 magic | u64 cursor | u8 mode | u64 snap_seq
//                                           | u64 last_poll_ms
#include "common.h"
#include <condition_variable>
#include <deque>
#include <map>
#include <signal.h>
#include <thread>

namespace sub {

static const uint32_t WAL_MAGIC   = 0x53554257; // "W BUS"
static const uint32_t SNAP_MAGIC  = 0x53554253; // "S BUS"
static const uint32_t CURS_MAGIC  = 0x53554243; // "C BUS"
static const uint8_t  MODE_NORMAL = 0;
static const uint8_t  MODE_PENDING = 1;

struct TermState {
    uint64_t cursor = NO_BATCH;
    uint8_t mode = MODE_NORMAL;
    uint64_t snap_seq = NO_BATCH;
    int64_t last_poll_ms = 0;
    uint64_t polls = 0, acks = 0;
};

struct Service {
    std::string dir;
    std::mutex mu;
    std::condition_variable cv;           // signalled when tip advances
    std::condition_variable compact_cv;   // signalled on cursor/arm changes
    // log + board
    int wal_fd = -1;
    std::deque<Batch> batches;            // full retained publication history
    std::vector<std::string> board;       // current full board, id indexed
    uint64_t tip = NO_BATCH;
    // terminals
    std::map<uint32_t, TermState> terms;
    // rebuild
    int rebuild_target = -1;
    bool compacting = false;
    // metrics
    struct Ev { int64_t ts; uint64_t bytes; };
    std::deque<Ev> write_events;
    uint64_t total_write_bytes = 0;
    uint64_t total_writes = 0;
    uint64_t total_snap_served = 0;
    int64_t start_ms = now_ms();

    Service() : board(MAX_ITEMS) {}

    std::string wal_path()  { return dir + "/wal.log"; }
    std::string snap_path() { return dir + "/snap.bin"; }
    std::string curs_dir()  { return dir + "/cursors"; }
    std::string cursor_path(uint32_t t) {
        return curs_dir() + "/t" + std::to_string(t);
    }

    // ------------------------------------------------------------ startup
    void start(const std::string &d) {
        dir = d;
        mkdir(dir.c_str(), 0755);
        mkdir(curs_dir().c_str(), 0755);
        load_snapshot();
        open_wal();
        replay_wal();
        load_cursors();
    }

    void load_snapshot() {
        std::string data;
        if (!read_file(snap_path(), data) || data.size() < 12) return;
        size_t o = 0;
        if (get_u32(data, o) != SNAP_MAGIC) return;
        uint64_t seq = get_u64(data, o);
        Snapshot snap;
        if (!Snapshot::decode(data.substr(o), snap)) {
            logf("SERVICE", "snapshot corrupt, ignoring");
            return;
        }
        for (const Op &op : snap.items) board[op.id] = op.value;
        tip = seq;
        logf("SERVICE", "loaded snapshot at batch %llu (%u slots)",
             (unsigned long long)seq, (unsigned)snap.items.size());
    }

    void open_wal() {
        wal_fd = open(wal_path().c_str(), O_RDWR | O_CREAT | O_APPEND, 0644);
        if (wal_fd < 0) { perror("open wal"); exit(1); }
        if (file_size(wal_path()) == 0) {
            std::string m; put_u32(m, WAL_MAGIC);
            if (!write_full(wal_fd, m.data(), m.size())) exit(1);
            fsync(wal_fd);
        }
    }

    void replay_wal() {
        std::string data;
        if (!read_file(wal_path(), data) || data.size() < 4) return;
        size_t o = 0;
        uint32_t magic = get_u32(data, o);
        if (magic != WAL_MAGIC) { logf("SERVICE", "wal magic bad"); exit(1); }
        uint64_t applied = 0;
        while (o < data.size()) {
            if (data.size() - o < 4) break;
            uint32_t len = get_u32(data, o);
            if (len == 0 || data.size() - o < len) break;
            Batch b;
            if (!Batch::decode(data, o, b)) { logf("SERVICE", "wal rec bad"); break; }
            if (b.seq <= tip) continue;      // already covered by snapshot
            apply_batch_locked(b);
            batches.push_back(std::move(b));
            ++applied;
        }
        logf("SERVICE", "wal replay: %llu batches, tip=%llu",
             (unsigned long long)applied, (unsigned long long)tip);
    }

    void load_cursors() {
        for (uint32_t t = 1; t <= 2; ++t) {
            std::string data;
            if (!read_file(cursor_path(t), data) || data.size() < 25)
                continue;
            size_t o = 0;
            if (get_u32(data, o) != CURS_MAGIC) continue;
            TermState st;
            st.cursor = get_u64(data, o);
            st.mode = (uint8_t)data[o++];
            st.snap_seq = get_u64(data, o);
            st.last_poll_ms = (int64_t)get_u64(data, o);
            terms[t] = st;
            logf("SERVICE", "restored term %u cursor=%llu mode=%s snap=%llu",
                 t, (unsigned long long)st.cursor,
                 st.mode == MODE_PENDING ? "PENDING" : "NORMAL",
                 (unsigned long long)st.snap_seq);
        }
    }

    void persist_cursor_locked(uint32_t t) {
        auto it = terms.find(t);
        if (it == terms.end()) return;
        const TermState &st = it->second;
        std::string s;
        put_u32(s, CURS_MAGIC);
        put_u64(s, st.cursor);
        s.push_back((char)st.mode);
        put_u64(s, st.snap_seq);
        put_u64(s, (uint64_t)st.last_poll_ms);
        write_file_atomic(cursor_path(t), s);
    }

    void apply_batch_locked(const Batch &b) {
        for (const Op &op : b.ops) {
            board[op.id] = op.value; // empty value withdraws the slot
        }
    }

    // ------------------------------------------------------------ write
    void handle_write(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t first_seq = 0, len = 0;
        if (!hdr_get_u64(hdr, "BATCH", first_seq) ||
            !hdr_get_u64(hdr, "LEN", len) || len > 64ull * 1024 * 1024) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        std::string body; body.resize(len);
        if (!c.get_bytes(&body[0], len)) { c.put_line("ERROR BODY"); return; }
        std::vector<Batch> incoming;
        size_t o = 0;
        while (o < body.size()) {
            Batch b;
            if (!Batch::decode(body, o, b)) {
                c.put_line("ERROR BAD_FRAME"); return;
            }
            incoming.push_back(std::move(b));
        }
        if (incoming.empty()) { c.put_line("ERROR EMPTY"); return; }

        std::unique_lock<std::mutex> lk(mu);
        uint64_t expect = first_seq;
        for (const Batch &b : incoming) {
            if (b.seq != expect) {
                c.put_line("ERROR SEQ_GAP EXPECT " + std::to_string(expect) +
                           " GOT " + std::to_string(b.seq));
                return;
            }
            ++expect;
            if (b.seq <= tip) continue; // idempotent replay after editor restart
            // validate before touching persistence
            for (const Op &op : b.ops) {
                if (op.id >= MAX_ITEMS || op.value.size() > MAX_VALUE) {
                    c.put_line("ERROR BAD_OP"); return;
                }
            }
        }
        uint64_t committed = 0, bytes = 0;
        int64_t ts = now_ms();
        for (Batch &b : incoming) {
            if (b.seq <= tip) continue;
            b.ts_ms = ts;
            std::string frame = b.encode();
            std::string rec; put_u32(rec, (uint32_t)frame.size());
            rec += frame;
            if (!write_full(wal_fd, rec.data(), rec.size()) ||
                fsync(wal_fd) != 0) {
                c.put_line("ERROR IO"); return;
            }
            apply_batch_locked(b);
            batches.push_back(std::move(b));
            tip = b.seq;
            ++committed;
            bytes += rec.size();
        }
        total_writes += committed;
        total_write_bytes += bytes;
        write_events.push_back({now_ms(), bytes});
        lk.unlock();
        cv.notify_all();
        c.put_line("OK BATCH " + std::to_string(first_seq + incoming.size() - 1)
                   + " TIP " + std::to_string(tip)
                   + " N " + std::to_string(committed));
    }

    // ------------------------------------------------------------ poll
    void handle_poll(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0, cursor = 0, maxb = 0;
        if (!hdr_get_u64(hdr, "TERM", term) ||
            !hdr_get_u64(hdr, "CURSOR", cursor) ||
            !hdr_get_u64(hdr, "MAX", maxb) || term == 0 || term > 99) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        maxb = std::min<uint64_t>(maxb ? maxb : 1 << 20, 16ull << 20);

        std::unique_lock<std::mutex> lk(mu);
        TermState &st = terms[(uint32_t)term];
        st.last_poll_ms = now_ms();
        ++st.polls;
        // A terminal that reconnects after a restart re-announces its cursor.
        if (cursor > st.cursor && st.mode == MODE_NORMAL) st.cursor = cursor;
        persist_cursor_locked((uint32_t)term);

        // Rebuild mode: no old history, wait for the prepared snapshot.
        if (st.mode == MODE_PENDING) {
            if (access(snap_path().c_str(), F_OK) != 0) {
                c.put_line("OK REBUILD_PENDING SNAP " +
                           std::to_string(st.snap_seq));
                return;
            }
            c.put_line("OK SNAP_READY SNAP " +
                       std::to_string(st.snap_seq));
            return;
        }

        // Long-poll: block briefly until something new is published.
        if (cursor >= tip) {
            cv.wait_for(lk, std::chrono::milliseconds(100),
                        [&] { return tip > cursor; });
        }
        if (cursor >= tip) {
            c.put_line("OK TIP " + std::to_string(tip) + " N 0 LEN 0");
            return;
        }
        // Gather frames in publication order, bounded by MAX bytes.
        std::string body;
        uint32_t n = 0;
        for (const Batch &b : batches) {
            if (b.seq <= cursor) continue;
            std::string f = b.encode();
            if (!body.empty() && body.size() + f.size() > maxb) break;
            body += f;
            ++n;
        }
        if (n == 0) { // cursor points before history retained range (shouldn't
            c.put_line("OK TIP " + std::to_string(tip) + " N 0 LEN 0");
            return;
        }
        c.put_line("OK TIP " + std::to_string(tip) + " N " +
                   std::to_string(n) + " LEN " + std::to_string(body.size()));
        c.put_bytes(body.data(), body.size());
    }

    void handle_ack(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0, cursor = 0;
        if (!hdr_get_u64(hdr, "TERM", term) ||
            !hdr_get_u64(hdr, "CURSOR", cursor) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        std::lock_guard<std::mutex> lk(mu);
        TermState &st = terms[(uint32_t)term];
        ++st.acks;
        if (cursor > st.cursor) st.cursor = cursor;
        st.last_poll_ms = now_ms();
        persist_cursor_locked(term);
        compact_cv.notify_all();
        c.put_line("OK CURSOR " + std::to_string(st.cursor) +
                   " TIP " + std::to_string(tip));
    }

    // ------------------------------------------------------------ rebuild
    void handle_rebuild(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0;
        if (!hdr_get_u64(hdr, "TERM", term) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        std::unique_lock<std::mutex> lk(mu);
        if (rebuild_target >= 0) {
            c.put_line("ERROR REBUILD_IN_PROGRESS TARGET " +
                       std::to_string(rebuild_target));
            return;
        }
        auto it = terms.find((uint32_t)term);
        if (it == terms.end()) terms[(uint32_t)term] = TermState();
        TermState &st = terms[(uint32_t)term];
        st.mode = MODE_PENDING;
        st.snap_seq = tip;
        rebuild_target = (int)term;
        compacting = true;
        persist_cursor_locked((uint32_t)term);
        uint64_t armed = tip;
        lk.unlock();
        compact_cv.notify_all();
        logf("SERVICE", "rebuild armed for term %u at batch %llu",
             term, (unsigned long long)armed);
        c.put_line("OK ARMED SNAP " + std::to_string(armed));
    }

    // Compaction runs on its own thread; it only proceeds once every
    // *other* (normal-mode) terminal has confirmed up to the tip, so no
    // live reader still needs the old WAL.
    void compaction_loop() {
        for (;;) {
            std::unique_lock<std::mutex> lk(mu);
            compact_cv.wait(lk, [&] { return compacting; });
            int target = rebuild_target;
            // Wait for quiescence: all normal terminals caught up.
            bool ok = compact_cv.wait_for(lk, std::chrono::seconds(60), [&] {
                for (auto &kv : terms) {
                    if ((int)kv.first == target) continue;
                    if (kv.second.mode == MODE_NORMAL &&
                        kv.second.cursor < tip)
                        return false;
                }
                return true;
            });
            if (!ok) { compacting = false; continue; }
            uint64_t base = tip;
            logf("SERVICE", "compaction start: base batch %llu, %zu retained",
                 (unsigned long long)base, batches.size());

            // 1. materialize full-board snapshot at base
            Snapshot snap;
            for (uint32_t id = 0; id < MAX_ITEMS; ++id)
                if (!board[id].empty()) snap.items.push_back({id, board[id]});
            std::string sdata;
            put_u32(sdata, SNAP_MAGIC);
            put_u64(sdata, base);
            sdata += snap.encode();

            // 2. rewrite WAL: magic + only batches newer than base
            std::string nwal; put_u32(nwal, WAL_MAGIC);
            for (const Batch &b : batches)
                if (b.seq > base) {
                    std::string f = b.encode();
                    put_u32(nwal, (uint32_t)f.size());
                    nwal += f;
                }
            // 3. build both files as temp names without the lock, then take
            //    the lock for the atomic swap so no WRITE can interleave.
            lk.unlock();
            std::string stmp = snap_path() + ".stage";
            std::string wtmp = wal_path() + ".stage";
            bool wok = write_file_atomic(stmp, sdata);
            bool lok = write_file_atomic(wtmp, nwal);
            lk.lock();
            if (wok && lok) {
                // No batch could have been appended while unlocked: any
                // concurrent WRITE blocks on this lock before touching wal_fd.
                wok = (rename(stmp.c_str(), snap_path().c_str()) == 0);
                lok = (rename(wtmp.c_str(), wal_path().c_str()) == 0);
                if (wok && lok) {
                    close(wal_fd);
                    wal_fd = open(wal_path().c_str(), O_RDWR | O_APPEND);
                    if (wal_fd < 0) { perror("reopen wal"); _exit(1); }
                }
            }
            if (!(wok && lok)) {
                unlink(stmp.c_str()); unlink(wtmp.c_str());
                logf("SERVICE", "compaction file write failed, aborting");
                compacting = false;
                rebuild_target = -1;
                continue;
            }
            // 4. release in-memory history no terminal can need again
            std::deque<Batch> kept;
            for (Batch &b : batches)
                if (b.seq > base) kept.push_back(std::move(b));
            batches.swap(kept);
            auto it = terms.find((uint32_t)target);
            if (it != terms.end()) it->second.snap_seq = base;
            compacting = false;
            logf("SERVICE", "compaction done: snap=%llu, retained now %zu",
                 (unsigned long long)base, batches.size());
            lk.unlock();
            cv.notify_all();
        }
    }

    void handle_snap(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0;
        if (!hdr_get_u64(hdr, "TERM", term) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        std::string data;
        if (!read_file(snap_path(), data) || data.size() < 12) {
            c.put_line("ERROR NO_SNAPSHOT"); return;
        }
        size_t o = 0;
        if (get_u32(data, o) != SNAP_MAGIC) {
            c.put_line("ERROR SNAP_CORRUPT"); return;
        }
        uint64_t seq = get_u64(data, o);
        std::string frame = data.substr(o);

        std::unique_lock<std::mutex> lk(mu);
        auto it = terms.find((uint32_t)term);
        if (it == terms.end() || it->second.mode != MODE_PENDING) {
            c.put_line("ERROR NOT_PENDING"); return;
        }
        lk.unlock();

        // Stream the snapshot; the terminal paces the download itself.
        if (!c.put_line("OK SNAP " + std::to_string(seq) +
                        " LEN " + std::to_string(frame.size()))) return;
        if (!c.put_bytes(frame.data(), frame.size())) return;

        lk.lock();
        TermState &st = terms[(uint32_t)term];
        st.mode = MODE_NORMAL;
        st.snap_seq = seq;
        st.cursor = seq;
        ++total_snap_served;
        persist_cursor_locked((uint32_t)term);
        if (rebuild_target == (int)term) rebuild_target = -1;
        lk.unlock();
        compact_cv.notify_all();
        logf("SERVICE", "term %llu snapshot delivered at batch %llu, normal mode",
             (unsigned long long)term, (unsigned long long)seq);
    }

    // ------------------------------------------------------------ observ.
    uint64_t persisted_bytes_locked() {
        uint64_t total = file_size(wal_path()) + file_size(snap_path());
        for (auto &kv : terms) total += file_size(cursor_path(kv.first));
        return total;
    }
    uint64_t lag_bytes_locked(const TermState &st) {
        if (st.mode == MODE_PENDING) return 0;
        uint64_t n = 0;
        for (const Batch &b : batches)
            if (b.seq > st.cursor) n += (uint64_t)b.encode().size();
        return n;
    }
    void handle_metrics(Conn &c) {
        std::lock_guard<std::mutex> lk(mu);
        int64_t t = now_ms();
        while (!write_events.empty() &&
               t - write_events.front().ts > 1000)
            write_events.pop_front();
        uint64_t rate = 0;
        for (auto &e : write_events) rate += e.bytes;
        std::string m;
        m += "now_ms " + std::to_string(t - start_ms) + "\n";
        m += "uptime_ms " + std::to_string(t - start_ms) + "\n";
        m += "tip_seq " + std::to_string(tip) + "\n";
        m += "retained_batches " + std::to_string(batches.size()) + "\n";
        m += "retained_bytes " +
             std::to_string([&] {
                 uint64_t n = 0;
                 for (auto &b : batches) n += b.encode().size();
                 return n;
             }()) + "\n";
        m += "persisted_bytes " + std::to_string(persisted_bytes_locked()) + "\n";
        m += "write_rate_bytes_s " + std::to_string(rate) + "\n";
        m += "write_total_bytes " + std::to_string(total_write_bytes) + "\n";
        m += "write_total_ops " + std::to_string(total_writes) + "\n";
        m += "rebuild_target " + std::to_string(rebuild_target) + "\n";
        m += "compacting " + std::to_string(compacting ? 1 : 0) + "\n";
        for (auto &kv : terms) {
            uint32_t id = kv.first; TermState &st = kv.second;
            std::string p = "term" + std::to_string(id) + "_";
            m += p + "cursor " + std::to_string(st.cursor) + "\n";
            m += p + "mode " +
                 std::to_string(st.mode == MODE_PENDING ? 1 : 0) + "\n";
            m += p + "snap_seq " + std::to_string(st.snap_seq) + "\n";
            m += p + "last_poll_age_ms " +
                 std::to_string(st.last_poll_ms ? t - st.last_poll_ms : -1) +
                 "\n";
            m += p + "lag_batches " +
                 std::to_string(tip > st.cursor && st.mode == MODE_NORMAL
                                    ? tip - st.cursor : 0) + "\n";
            m += p + "lag_bytes " +
                 std::to_string(lag_bytes_locked(st)) + "\n";
            m += p + "polls " + std::to_string(st.polls) + "\n";
            m += p + "acks " + std::to_string(st.acks) + "\n";
        }
        m += "END\n";
        c.put_bytes(m.data(), m.size());
    }

    void handle_state(Conn &c) {
        std::lock_guard<std::mutex> lk(mu);
        std::string s = "OK TIP " + std::to_string(tip) +
                        " PERSISTED " +
                        std::to_string(persisted_bytes_locked());
        for (auto &kv : terms) {
            s += " TERM " + std::to_string(kv.first) +
                 " CURSOR " + std::to_string(kv.second.cursor) +
                 " MODE " + std::to_string(kv.second.mode) +
                 " LAG " + std::to_string(lag_bytes_locked(kv.second));
        }
        c.put_line(s);
    }

    // ------------------------------------------------------------ dispatch
    void client_main(int fd) {
        Conn c(fd);
        for (;;) {
            std::string line;
            if (!c.get_line(line)) break;
            auto h = tokenize(line);
            if (h.empty()) break;
            const std::string &cmd = h[0];
            if (cmd == "WRITE")        handle_write(c, h);
            else if (cmd == "POLL")    handle_poll(c, h);
            else if (cmd == "ACK")     handle_ack(c, h);
            else if (cmd == "SNAP")    handle_snap(c, h);
            else if (cmd == "REBUILD") handle_rebuild(c, h);
            else if (cmd == "METRICS") handle_metrics(c);
            else if (cmd == "STATE")   handle_state(c);
            else if (cmd == "PING")    c.put_line("PONG");
            else { c.put_line("ERROR UNKNOWN_CMD"); break; }
        }
        c.close();
    }
};

static Service g_svc;
static void on_term(int) { _exit(0); }

int sub_main(int argc, char **argv) {
    if (argc < 5 || std::string(argv[1]) != "--port" ||
        std::string(argv[3]) != "--dir") {
        fprintf(stderr, "usage: service --port P --dir D\n");
        return 2;
    }
    uint16_t port = (uint16_t)atoi(argv[2]);
    signal(SIGTERM, on_term);
    signal(SIGPIPE, SIG_IGN);

    g_svc.start(argv[4]);
    std::thread(&Service::compaction_loop, &g_svc).detach();

    int lfd = tcp_listen(port);
    if (lfd < 0) return 1;
    logf("SERVICE", "listening on 127.0.0.1:%u, dir=%s", port, argv[4]);
    for (;;) {
        sockaddr_in pa{}; socklen_t pl = sizeof(pa);
        int fd = accept(lfd, (sockaddr *)&pa, &pl);
        if (fd < 0) {
            if (errno == EINTR) continue;
            continue;
        }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        std::thread(&Service::client_main, &g_svc, fd).detach();
    }
}

} // namespace sub

int main(int argc, char **argv) { return sub::sub_main(argc, argv); }
