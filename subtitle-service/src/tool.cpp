// tool.cpp — small client used by the replay harness.
//
// subcommands:
//   metrics PORT                 dump METRICS to stdout
//   state   PORT                 dump STATE
//   dirsize DIR                  print sum of logical file sizes in bytes
//   ctrl    PORT CMD [args...]   send a control command to a terminal
//   wait-cursor PORT TERM SEQ TIMEOUT_MS
//                                block until terminal cursor reaches SEQ
#include "common.h"
#include <dirent.h>
#include <signal.h>

using namespace sub;

static int request(uint16_t port, const std::string &line,
                   std::string *body_out = nullptr,
                   std::string *head_out = nullptr) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        int fd = tcp_connect(port);
        if (fd < 0) { sleep_ms(50); continue; }
        Conn c(fd);
        if (!c.put_line(line)) { c.close(); sleep_ms(50); continue; }
        std::string head;
        if (!c.get_line(head)) { c.close(); sleep_ms(50); continue; }
        if (head_out) *head_out = head;
        if (body_out) {
            auto h = tokenize(head);
            uint64_t len = 0;
            hdr_get_u64(h, "LEN", len);
            body_out->resize((size_t)len);
            if (len && !c.get_bytes(&(*body_out)[0], (size_t)len)) {
                c.close(); sleep_ms(50); continue;
            }
        }
        c.close();
        return 0;
    }
    return -1;
}

static int64_t dir_size(const std::string &dir) {
    int64_t total = 0;
    auto walk = [&](auto &self, const std::string &p) -> void {
        DIR *d = opendir(p.c_str());
        if (!d) return;
        struct dirent *e;
        while ((e = readdir(d))) {
            if (e->d_name[0] == '.') continue;
            std::string q = p + "/" + e->d_name;
            struct stat st;
            if (stat(q.c_str(), &st) != 0) continue;
            if (S_ISDIR(st.st_mode)) self(self, q);
            else if (S_ISREG(st.st_mode)) total += st.st_size;
        }
        closedir(d);
    };
    walk(walk, dir);
    return total;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);
    if (argc < 3) {
        fprintf(stderr,
                "usage: tool metrics|state PORT | dirsize DIR |"
                " ctrl PORT CMD... | wait-cursor PORT TERM SEQ TIMEOUT\n");
        return 2;
    }
    std::string cmd = argv[1];
    if (cmd == "metrics") {
        // METRICS has no header line: the reply is the key/value block itself,
        // terminated by END.
        uint16_t port = (uint16_t)atoi(argv[2]);
        int fd = tcp_connect(port);
        if (fd < 0) return 1;
        Conn c(fd);
        if (!c.put_line("METRICS")) return 1;
        for (;;) {
            std::string line;
            if (!c.get_line(line)) break;
            fputs(line.c_str(), stdout); fputc('\n', stdout);
            if (line == "END") break;
        }
        return 0;
    }
    if (cmd == "state") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        std::string head;
        if (request(port, "STATE", nullptr, &head) != 0)
            return 1;
        puts(head.c_str());
        return 0;
    }
    if (cmd == "backfill") {
        // backfill PORT FROM TO LEN SEED [CORRUPT_SEQ TRUNC_BYTES]
        //   submit the deterministic source trajectory for batches FROM..TO;
        //   if CORRUPT_SEQ is given, truncate that batch's first payload by
        //   TRUNC_BYTES to simulate corrupted source (conflict must reject).
        uint16_t port = (uint16_t)atoi(argv[2]);
        uint64_t from = strtoull(argv[3], nullptr, 10);
        uint64_t to = strtoull(argv[4], nullptr, 10);
        uint32_t len = argc > 5 ? (uint32_t)atoi(argv[5]) : 4096;
        uint64_t seed = argc > 6 ? strtoull(argv[6], nullptr, 0) : 0xC0FFEE;
        uint64_t corrupt = argc > 7 ? strtoull(argv[7], nullptr, 10) : 0;
        uint32_t trunc = argc > 8 ? (uint32_t)atoi(argv[8]) : 0;
        std::string body;
        for (uint64_t s = from; s <= to; ++s) {
            Batch b = make_batch(s, 0, 32, len, seed);
            if (corrupt && s == corrupt && !b.ops.empty())
                b.ops[0].value.resize(
                    b.ops[0].value.size() > trunc
                        ? b.ops[0].value.size() - trunc : 0);
            body += b.encode();
        }
        int fd = tcp_connect(port);
        if (fd < 0) { fprintf(stderr, "connect failed\n"); return 1; }
        Conn c(fd);
        c.put_line("BACKFILL BATCH " + std::to_string(from) +
                   " LEN " + std::to_string(body.size()));
        c.put_bytes(body.data(), body.size());
        std::string head;
        if (!c.get_line(head)) return 1;
        puts(head.c_str());
        return head.rfind("OK", 0) == 0 ? 0 : 1;
    }
    if (cmd == "rebuild") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        uint32_t term = (uint32_t)atoi(argv[3]);
        std::string head;
        if (request(port, "REBUILD TERM " + std::to_string(term),
                    nullptr, &head) != 0) return 1;
        puts(head.c_str());
        return head.rfind("OK", 0) == 0 ? 0 : 1;
    }
    if (cmd == "dirsize") {
        printf("%lld\n", (long long)dir_size(argv[2]));
        return 0;
    }
    if (cmd == "refboard") {
        // refboard FILE TIP [SEED] [LEN] — dump the terminal-style reference
        // board for the deterministic 32-op trajectory over batches 1..TIP.
        std::string path = argv[2];
        uint64_t tip = strtoull(argv[3], nullptr, 10);
        uint64_t seed = argc > 4 ? strtoull(argv[4], nullptr, 0) : 0xC0FFEE;
        uint32_t vlen = argc > 5 ? (uint32_t)atoi(argv[5]) : 4096;
        std::vector<std::string> board(MAX_ITEMS);
        for (uint64_t s = 1; s <= tip; ++s) {
            Batch b = make_batch(s, 0, 32, vlen, seed);
            for (const Op &op : b.ops) board[op.id] = op.value;
        }
        std::string s = "CURSOR " + std::to_string(tip) +
                        " HASH " + board_hash(board) +
                        " APPLIED " + std::to_string(tip) +
                        " SWITCHES 0 PENDING 0\n";
        for (uint32_t id = 0; id < MAX_ITEMS; ++id) {
            if (board[id].empty()) continue;
            s += "ITEM " + std::to_string(id) +
                 " LEN " + std::to_string(board[id].size()) +
                 " HASH " + sha256_hex(board[id]) + "\n";
        }
        s += "END\n";
        if (!write_file_atomic(path, s)) { fprintf(stderr, "write failed\n"); return 1; }
        printf("refboard %s tip=%llu hash=%s\n", path.c_str(),
               (unsigned long long)tip, board_hash(board).c_str());
        return 0;
    }
    if (cmd == "ctrl") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        std::string line;
        for (int i = 3; i < argc; ++i) { line += argv[i]; line += ' '; }
        if (!line.empty()) line.pop_back();
        std::string head;
        // DUMP/DUMP_AT_SWITCH/EVENTS return framed bodies
        if (line.rfind("DUMP", 0) == 0 || line == "EVENTS") {
            std::string body;
            if (request(port, line, &body, &head) != 0) return 1;
            puts(head.c_str());
            fputs(body.c_str(), stdout);
        } else {
            if (request(port, line, nullptr, &head) != 0) return 1;
            puts(head.c_str());
        }
        return 0;
    }
    if (cmd == "wait-cursor") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        uint32_t term = (uint32_t)atoi(argv[3]);
        uint64_t want = strtoull(argv[4], nullptr, 10);
        int64_t timeout = atoll(argv[5]);
        int64_t deadline = now_ms() + timeout;
        while (now_ms() < deadline) {
            int fd = tcp_connect(port);
            if (fd >= 0) {
                Conn c(fd);
                c.put_line("STATE");
                std::string line;
                if (c.get_line(line)) {
                    auto h = tokenize(line);
                    // find TERM block
                    for (size_t i = 0; i + 2 < h.size(); ++i)
                        if (h[i] == "TERM" &&
                            (uint32_t)atoi(h[i + 1].c_str()) == term &&
                            h[i + 2] == "CURSOR") {
                            uint64_t cur = strtoull(h[i + 3].c_str(), 0, 10);
                            if (cur >= want) {
                                printf("OK cursor=%llu\n",
                                       (unsigned long long)cur);
                                return 0;
                            }
                        }
                }
                c.close();
            }
            sleep_ms(50);
        }
        printf("TIMEOUT waiting term %u cursor %llu\n", term,
               (unsigned long long)want);
        return 1;
    }
    fprintf(stderr, "unknown subcommand %s\n", cmd.c_str());
    return 2;
}
