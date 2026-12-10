// service.cpp — the subtitle storage service (single persistent process).
//
// Custom line-framed TCP protocol on loopback, served on TWO listeners that
// share one Service instance: the primary line (--port) and the optional
// backup receiving line (--backup-port).  Every request is tagged with the
// listener it arrived on for per-line metrics/connection accounting.
//   request header : one text line, tokens separated by spaces, '\n' ended
//   request body   : binary, length given by LEN in the header
//   response header: one text line starting OK / ERROR
//   response body  : binary frames (BAT/SNAP), length given in the header
//
// Commands:
//   WRITE BATCH <b> LEN <n>            body: n*Batch frame (b first batch id)
//   POLL TERM <t> CURSOR <c> MAX <m>  (accepted on either line)
//       OK TIP <t> [N <k> LEN <n>]     (body: k Batch frames)
//       OK REBUILD_PENDING SNAP <s> / OK SNAP_READY SNAP <s>
//   ACK TERM <t> CURSOR <c>            (accepted on either line)
//   BACKUP HELLO TERM <t> CURSOR <c>   backup standby control only (no body)
//       OK BACKUP TERM <t> BEAT <n> SWITCH <0|1> TIP <t> CURSOR <c> LINE <..>
//   LINE SWITCH TERM <t> [LINE backup|primary]
//       OK LINE_SWITCH TERM <t> LINE <l> AT <tip>   (arm per-term swap)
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
    int64_t last_poll_ms = 0;          // last data-plane POLL/ACK on EITHER line
    int64_t last_primary_data_ms = 0;
    int64_t last_backup_data_ms = 0;
    int64_t last_backup_beat_ms = 0;   // last BACKUP HELLO (control only)
    uint64_t polls = 0, acks = 0;
    uint64_t primary_polls = 0, backup_polls = 0;
    uint64_t primary_acks = 0, backup_acks = 0;
    uint64_t primary_batch_frames = 0, primary_batch_bytes = 0;
    uint64_t backup_batch_frames = 0, backup_batch_bytes = 0;
    uint64_t backup_beats = 0;
    int active_line = LINE_PRIMARY;    // line of the latest data activity
    bool switch_req = false;          // armed by LINE SWITCH, consumed on backup POLL
    int64_t switch_req_ms = 0;
    uint64_t switches = 0;
    uint64_t primary_conns = 0, backup_conns = 0; // live registered connections
};

struct Service {
    std::string dir;
    uint16_t primary_port = 0, backup_port = 0;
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
    // live client connections registered by their first TERM-bearing request
    struct ConnRef { uint32_t term; int line; };
    std::map<int, ConnRef> conn_reg;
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

    // ------------------------------------------------------------ line conns
    // Called with mu held from the first TERM-bearing request on a conn.
    void register_conn_locked(int fd, uint32_t term, int line) {
        if (conn_reg.count(fd)) return;
        conn_reg[fd] = ConnRef{term, line};
        TermState &st = terms[term];
        if (line == LINE_BACKUP) ++st.backup_conns;
        else ++st.primary_conns;
    }
    void on_conn_closed(int fd) {
        std::lock_guard<std::mutex> lk(mu);
        auto it = conn_reg.find(fd);
        if (it == conn_reg.end()) return;
        TermState &st = terms[it->second.term];
        if (it->second.line == LINE_BACKUP) {
            if (st.backup_conns > 0) --st.backup_conns;
        } else {
            if (st.primary_conns > 0) --st.primary_conns;
        }
        conn_reg.erase(it);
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
    void handle_poll(Conn &c, const std::vector<std::string> &hdr, int line) {
        uint64_t term = 0, cursor = 0, maxb = 0;
        if (!hdr_get_u64(hdr, "TERM", term) ||
            !hdr_get_u64(hdr, "CURSOR", cursor) ||
            !hdr_get_u64(hdr, "MAX", maxb) || term == 0 || term > 99) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        maxb = std::min<uint64_t>(maxb ? maxb : 1 << 20, 16ull << 20);

        std::string reply_head, body;
        {
            std::unique_lock<std::mutex> lk(mu);
            TermState &st = terms[(uint32_t)term];
            int64_t now = now_ms();
            st.last_poll_ms = now;
            if (line == LINE_BACKUP) {
                st.last_backup_data_ms = now;
                ++st.backup_polls;
            } else {
                st.last_primary_data_ms = now;
                ++st.primary_polls;
            }
            ++st.polls;
            register_conn_locked(c.fd, (uint32_t)term, line);
            // A terminal that reconnects after a restart re-announces its cursor.
            if (cursor > st.cursor && st.mode == MODE_NORMAL) st.cursor = cursor;
            persist_cursor_locked((uint32_t)term);

            // Consume a pending line switch the instant the terminal polls on
            // the backup line: that is the data-plane proof the swap landed.
            if (line == LINE_BACKUP) {
                st.active_line = LINE_BACKUP;
                if (st.switch_req) {
                    st.switch_req = false;
                    ++st.switches;
                    logf("SERVICE", "term %llu line switch completed on backup "
                                    "at cursor %llu",
                         (unsigned long long)term,
                         (unsigned long long)st.cursor);
                }
            } else if (!st.switch_req) {
                st.active_line = LINE_PRIMARY;
            }

            // Rebuild mode: no old history, wait for the prepared snapshot.
            if (st.mode == MODE_PENDING) {
                if (access(snap_path().c_str(), F_OK) != 0) {
                    reply_head = "OK REBUILD_PENDING SNAP " +
                                 std::to_string(st.snap_seq);
                } else {
                    reply_head = "OK SNAP_READY SNAP " +
                                 std::to_string(st.snap_seq);
                }
            } else {
                // Long-poll: block briefly until something new is published.
                if (cursor >= tip) {
                    cv.wait_for(lk, std::chrono::milliseconds(100),
                                [&] { return tip > cursor; });
                }
                if (cursor >= tip) {
                    reply_head = "OK TIP " + std::to_string(tip) +
                                 " N 0 LEN 0";
                } else {
                    // Gather frames in publication order, bounded by MAX bytes.
                    uint32_t n = 0;
                    for (const Batch &b : batches) {
                        if (b.seq <= cursor) continue;
                        std::string f = b.encode();
                        if (!body.empty() && body.size() + f.size() > maxb) break;
                        body += f;
                        ++n;
                    }
                    if (n == 0) { // cursor before retained range (shouldn't)
                        reply_head = "OK TIP " + std::to_string(tip) +
                                     " N 0 LEN 0";
                    } else {
                        if (line == LINE_BACKUP) {
                            st.backup_batch_frames += n;
                            st.backup_batch_bytes += body.size();
                        } else {
                            st.primary_batch_frames += n;
                            st.primary_batch_bytes += body.size();
                        }
                        reply_head = "OK TIP " + std::to_string(tip) +
                                     " N " + std::to_string(n) +
                                     " LEN " + std::to_string(body.size());
                    }
                }
            }
        }
        // Network I/O happens WITHOUT the service mutex: a stalled/slow line
        // must never block editor WRITEs or METRICS sampling.
        if (!c.put_line(reply_head)) return;
        if (!body.empty()) c.put_bytes(body.data(), body.size());
    }

    void handle_ack(Conn &c, const std::vector<std::string> &hdr, int line) {
        uint64_t term = 0, cursor = 0;
        if (!hdr_get_u64(hdr, "TERM", term) ||
            !hdr_get_u64(hdr, "CURSOR", cursor) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        std::string reply;
        {
            std::lock_guard<std::mutex> lk(mu);
            TermState &st = terms[(uint32_t)term];
            int64_t now = now_ms();
            st.last_poll_ms = now;
            if (line == LINE_BACKUP) {
                st.last_backup_data_ms = now;
                ++st.backup_acks;
            } else {
                st.last_primary_data_ms = now;
                ++st.primary_acks;
            }
            ++st.acks;
            register_conn_locked(c.fd, (uint32_t)term, line);
            if (cursor > st.cursor) st.cursor = cursor;
            persist_cursor_locked(term);
            compact_cv.notify_all();
            reply = "OK CURSOR " + std::to_string(st.cursor) +
                    " TIP " + std::to_string(tip);
        }
        c.put_line(reply);
    }

    // ------------------------------------------------------------ backup line
    // Standby control channel: tiny request/reply only, NEVER batch bodies.
    // The SWITCH flag is the public-service half of an approved line swap;
    // the terminal promotes this (or a fresh) backup data connection when it
    // observes the flag.
    void handle_backup_hello(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0, cursor = 0;
        if (!hdr_get_u64(hdr, "TERM", term) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        hdr_get_u64(hdr, "CURSOR", cursor);
        std::string reply;
        {
            std::lock_guard<std::mutex> lk(mu);
            TermState &st = terms[(uint32_t)term];
            st.last_backup_beat_ms = now_ms();
            ++st.backup_beats;
            register_conn_locked(c.fd, (uint32_t)term, LINE_BACKUP);
            reply = "OK BACKUP TERM " + std::to_string(term) +
                   " BEAT " + std::to_string(st.backup_beats) +
                   " SWITCH " + (st.switch_req ? "1" : "0") +
                   " TIP " + std::to_string(tip) +
                   " CURSOR " + std::to_string(st.cursor) +
                   " LINE " + (st.active_line == LINE_BACKUP ? "backup"
                                                           : "primary");
        }
        c.put_line(reply);
    }

    // Duty-officer / watchdog public interface: arm a per-terminal line swap.
    // Only the named terminal is affected; every other terminal keeps using
    // its current line.  The old line is never touched by the service.
    // Header shape: "LINE SWITCH TERM <t> [LINE backup|primary]".  Note the
    // command word itself is the first "LINE" token, so the target key is the
    // "LINE" token at index >= 1.
    void handle_line_switch(Conn &c, const std::vector<std::string> &hdr) {
        uint64_t term = 0;
        if (!hdr_get_u64(hdr, "TERM", term) || term == 0) {
            c.put_line("ERROR BAD_HEADER"); return;
        }
        int target = LINE_BACKUP;
        for (size_t i = 1; i + 1 < hdr.size(); ++i) {
            if (hdr[i] == "LINE") {
                const std::string &v = hdr[i + 1];
                if (v == "primary") target = LINE_PRIMARY;
                else if (v == "backup") target = LINE_BACKUP;
                else { c.put_line("ERROR BAD_LINE"); return; }
                break;
            }
        }
        uint64_t armed_at;
        {
            std::lock_guard<std::mutex> lk(mu);
            TermState &st = terms[(uint32_t)term];
            if (target == LINE_BACKUP) {
                st.switch_req = true;
                st.switch_req_ms = now_ms();
            } else {
                st.switch_req = false;
            }
            armed_at = tip;
        }
        logf("SERVICE", "LINE SWITCH armed term %llu -> %s at tip %llu",
             (unsigned long long)term, target == LINE_BACKUP ? "backup" : "primary",
             (unsigned long long)armed_at);
        c.put_line("OK LINE_SWITCH TERM " + std::to_string(term) +
                   " LINE " + (target == LINE_BACKUP ? "backup" : "primary") +
                   " AT " + std::to_string(armed_at));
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
        std::string m;
        {
            std::lock_guard<std::mutex> lk(mu);
            int64_t t = now_ms();
            while (!write_events.empty() &&
                   t - write_events.front().ts > 1000)
                write_events.pop_front();
            uint64_t rate = 0;
            for (auto &e : write_events) rate += e.bytes;
            m += "now_ms " + std::to_string(t - start_ms) + "\n";
            m += "uptime_ms " + std::to_string(t - start_ms) + "\n";
            m += "primary_port " + std::to_string(primary_port) + "\n";
            m += "backup_port " + std::to_string(backup_port) + "\n";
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
                m += p + "primary_poll_age_ms " +
                     std::to_string(st.last_primary_data_ms
                                        ? t - st.last_primary_data_ms : -1) +
                     "\n";
                m += p + "backup_data_age_ms " +
                     std::to_string(st.last_backup_data_ms
                                        ? t - st.last_backup_data_ms : -1) +
                     "\n";
                m += p + "backup_beat_age_ms " +
                     std::to_string(st.last_backup_beat_ms
                                        ? t - st.last_backup_beat_ms : -1) +
                     "\n";
                m += p + "line " + std::to_string(st.active_line) + "\n";
                m += p + "switch_req " + std::to_string(st.switch_req ? 1 : 0) + "\n";
                m += p + "switch_age_ms " +
                     std::to_string(st.switch_req && st.switch_req_ms
                                        ? t - st.switch_req_ms : 0) + "\n";
                m += p + "switches " + std::to_string(st.switches) + "\n";
                m += p + "primary_conns " + std::to_string(st.primary_conns) + "\n";
                m += p + "backup_conns " + std::to_string(st.backup_conns) + "\n";
                m += p + "lag_batches " +
                     std::to_string(tip > st.cursor && st.mode == MODE_NORMAL
                                        ? tip - st.cursor : 0) + "\n";
                m += p + "lag_bytes " +
                     std::to_string(lag_bytes_locked(st)) + "\n";
                m += p + "polls " + std::to_string(st.polls) + "\n";
                m += p + "acks " + std::to_string(st.acks) + "\n";
                m += p + "primary_polls " + std::to_string(st.primary_polls) + "\n";
                m += p + "backup_polls " + std::to_string(st.backup_polls) + "\n";
                m += p + "primary_acks " + std::to_string(st.primary_acks) + "\n";
                m += p + "backup_acks " + std::to_string(st.backup_acks) + "\n";
                m += p + "primary_batch_frames " +
                     std::to_string(st.primary_batch_frames) + "\n";
                m += p + "primary_batch_bytes " +
                     std::to_string(st.primary_batch_bytes) + "\n";
                m += p + "backup_batch_frames " +
                     std::to_string(st.backup_batch_frames) + "\n";
                m += p + "backup_batch_bytes " +
                     std::to_string(st.backup_batch_bytes) + "\n";
                m += p + "backup_beats " + std::to_string(st.backup_beats) + "\n";
            }
            m += "END\n";
        }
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
                 " LAG " + std::to_string(lag_bytes_locked(kv.second)) +
                 " LINE " + (kv.second.active_line == LINE_BACKUP
                                 ? "backup" : "primary") +
                 " SWITCH_REQ " + (kv.second.switch_req ? "1" : "0");
        }
        c.put_line(s);
    }

    // ------------------------------------------------------------ dispatch
    void client_main(int fd, int line_kind) {
        Conn c(fd);
        for (;;) {
            std::string line;
            if (!c.get_line(line)) break;
            auto h = tokenize(line);
            if (h.empty()) break;
            const std::string &cmd = h[0];
            if (cmd == "WRITE")        handle_write(c, h);
            else if (cmd == "POLL")    handle_poll(c, h, line_kind);
            else if (cmd == "ACK")     handle_ack(c, h, line_kind);
            else if (cmd == "BACKUP")  handle_backup_hello(c, h);
            else if (cmd == "LINE") {
                if (h.size() >= 2 && h[1] == "SWITCH")
                    handle_line_switch(c, h);
                else { c.put_line("ERROR UNKNOWN_LINE_CMD"); break; }
            }
            else if (cmd == "SNAP")    handle_snap(c, h);
            else if (cmd == "REBUILD") handle_rebuild(c, h);
            else if (cmd == "METRICS") handle_metrics(c);
            else if (cmd == "STATE")   handle_state(c);
            else if (cmd == "PING")    c.put_line("PONG");
            else { c.put_line("ERROR UNKNOWN_CMD"); break; }
        }
        on_conn_closed(fd);
        c.close();
    }
};

static Service g_svc;
static void on_term(int) { _exit(0); }

static void accept_loop(int lfd, int line_kind) {
    for (;;) {
        sockaddr_in pa{}; socklen_t pl = sizeof(pa);
        int fd = accept(lfd, (sockaddr *)&pa, &pl);
        if (fd < 0) {
            if (errno == EINTR) continue;
            continue;
        }
        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        std::thread(&Service::client_main, &g_svc, fd, line_kind).detach();
    }
}

int sub_main(int argc, char **argv) {
    uint16_t port = 0, backup_port = 0;
    std::string dir;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (a == "--backup-port" && i + 1 < argc)
            backup_port = (uint16_t)atoi(argv[++i]);
        else if (a == "--dir" && i + 1 < argc) dir = argv[++i];
    }
    if (!port || dir.empty()) {
        fprintf(stderr,
                "usage: service --port P --dir D [--backup-port B]\n");
        return 2;
    }
    signal(SIGTERM, on_term);
    signal(SIGPIPE, SIG_IGN);

    g_svc.primary_port = port;
    g_svc.backup_port = backup_port;
    g_svc.start(dir);
    std::thread(&Service::compaction_loop, &g_svc).detach();

    int lfd = tcp_listen(port);
    if (lfd < 0) return 1;
    logf("SERVICE", "primary line listening on 127.0.0.1:%u, dir=%s",
         port, dir.c_str());
    if (backup_port) {
        int blfd = tcp_listen(backup_port);
        if (blfd < 0) return 1;
        logf("SERVICE", "backup line listening on 127.0.0.1:%u (control-only "
                        "standby until a LINE SWITCH)", backup_port);
        std::thread(accept_loop, blfd, LINE_BACKUP).detach();
    }
    accept_loop(lfd, LINE_PRIMARY);
    return 0;
}

} // namespace sub

int main(int argc, char **argv) { return sub::sub_main(argc, argv); }
