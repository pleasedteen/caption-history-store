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

// METRICS is a raw text block ("key value" lines terminated by END), not the
// header+LEN framing used by binary responses; read it line by line.
static int metrics_dump(uint16_t port) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        int fd = tcp_connect(port);
        if (fd < 0) { sleep_ms(50); continue; }
        Conn c(fd);
        if (!c.put_line("METRICS")) { c.close(); sleep_ms(50); continue; }
        std::string all, line;
        bool got_end = false;
        for (;;) {
            if (!c.get_line(line)) break;
            all += line; all += '\n';
            if (line == "END") { got_end = true; break; }
        }
        c.close();
        if (got_end) { fputs(all.c_str(), stdout); return 0; }
        sleep_ms(50);
    }
    return 1;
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
                " ctrl PORT CMD... | wait-cursor PORT TERM SEQ TIMEOUT |"
                " rebuild PORT TERM | switch-line PORT TERM [backup|primary]\n");
        return 2;
    }
    std::string cmd = argv[1];
    if (cmd == "metrics") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        return metrics_dump(port);
    }
    if (cmd == "metrics" || cmd == "state") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        std::string head, body;
        if (request(port, cmd == "metrics" ? "METRICS" : "STATE",
                    cmd == "metrics" ? &body : nullptr, &head) != 0)
            return 1;
        if (cmd == "metrics") fputs(body.c_str(), stdout);
        else puts(head.c_str());
        return 0;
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
    if (cmd == "switch-line") {
        uint16_t port = (uint16_t)atoi(argv[2]);
        uint32_t term = (uint32_t)atoi(argv[3]);
        std::string line = "backup";
        if (argc >= 5) line = argv[4];
        std::string head;
        if (request(port, "LINE SWITCH TERM " + std::to_string(term) +
                              " LINE " + line,
                    nullptr, &head) != 0) return 1;
        puts(head.c_str());
        return head.rfind("OK", 0) == 0 ? 0 : 1;
    }
    if (cmd == "dirsize") {
        printf("%lld\n", (long long)dir_size(argv[2]));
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
