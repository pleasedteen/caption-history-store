// common.h — shared primitives for the subtitle storage service.
// No external dependencies: POSIX sockets, a tiny framing codec,
// SHA-256 (FIPS 180-4), deterministic PRNG and framed file I/O.
#pragma once
#include <atomic>
#include <chrono>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <string>
#include <unistd.h>
#include <vector>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/stat.h>

namespace sub {

// ---------------------------------------------------------------- logging
inline std::mutex g_log_mu;
inline void logf(const char *tag, const char *fmt, ...) {
    std::lock_guard<std::mutex> lk(g_log_mu);
    using namespace std::chrono;
    auto ms = duration_cast<milliseconds>(
                  steady_clock::now().time_since_epoch()).count();
    printf("[%7lldms %-7s] ", (long long)ms, tag);
    va_list ap; va_start(ap, fmt); vprintf(fmt, ap); va_end(ap);
    printf("\n"); fflush(stdout);
}

// ---------------------------------------------------------------- time
inline int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(
               steady_clock::now().time_since_epoch()).count();
}
inline void sleep_ms(int64_t ms) {
    if (ms <= 0) return;
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, nullptr);
}

// ---------------------------------------------------------------- sockets
inline int tcp_listen(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); return -1; }
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    if (bind(fd, (sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); close(fd); return -1;
    }
    if (listen(fd, 64) < 0) { perror("listen"); close(fd); return -1; }
    return fd;
}
inline int tcp_connect(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    if (connect(fd, (sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd); return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}
inline bool write_full(int fd, const void *p, size_t n) {
    const char *b = (const char *)p;
    while (n) {
        ssize_t k = write(fd, b, n);
        if (k > 0) { b += k; n -= (size_t)k; }
        else if (k < 0 && (errno == EINTR)) continue;
        else return false;
    }
    return true;
}
inline bool read_full(int fd, void *p, size_t n) {
    char *b = (char *)p;
    while (n) {
        ssize_t k = read(fd, b, n);
        if (k > 0) { b += k; n -= (size_t)k; }
        else if (k == 0) return n == 0;
        else if (errno == EINTR) continue;
        else return false;
    }
    return true;
}

// A connection with a small buffered reader for framed messages.
struct Conn {
    int fd = -1;
    char rbuf[1 << 16];
    size_t rpos = 0, rlen = 0;
    Conn() = default;
    explicit Conn(int f) : fd(f) {}
    bool get_byte(char &c) {
        if (rpos == rlen) {
            ssize_t k = read(fd, rbuf, sizeof(rbuf));
            if (k <= 0) return false;
            rpos = 0; rlen = (size_t)k;
        }
        c = rbuf[rpos++];
        return true;
    }
    // Read a single '\n'-terminated header line (newline stripped).
    bool get_line(std::string &out) {
        out.clear();
        char c;
        for (;;) {
            if (!get_byte(c)) return false;
            if (c == '\n') return true;
            out.push_back(c);
        }
    }
    bool get_bytes(void *p, size_t n) {
        char *b = (char *)p;
        while (n) {
            if (rpos < rlen) {
                size_t take = std::min(n, rlen - rpos);
                memcpy(b, rbuf + rpos, take);
                rpos += take; b += take; n -= take;
            } else {
                ssize_t k = read(fd, b, n);
                if (k > 0) { b += k; n -= (size_t)k; }
                else if (k == 0) return n == 0;
                else if (errno == EINTR) continue;
                else return false;
            }
        }
        return true;
    }
    bool put_bytes(const void *p, size_t n) {
        return write_full(fd, p, n);
    }
    bool put_line(const std::string &s) {
        if (!write_full(fd, s.data(), s.size())) return false;
        return write_full(fd, "\n", 1);
    }
    void close() { if (fd >= 0) { ::close(fd); fd = -1; } }
};

// Parse a "KEY VALUE KEY VALUE ..." style header into tokens.
inline std::vector<std::string> tokenize(const std::string &s) {
    std::vector<std::string> out;
    size_t i = 0;
    while (i < s.size()) {
        while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) ++i;
        size_t j = i;
        while (j < s.size() && s[j] != ' ' && s[j] != '\t') ++j;
        if (j > i) out.emplace_back(s.substr(i, j - i));
        i = j;
    }
    return out;
}
// Find the value following key; returns false when absent.
inline bool hdr_get(const std::vector<std::string> &t, const char *key,
                    std::string &val) {
    for (size_t i = 0; i + 1 < t.size(); ++i)
        if (t[i] == key) { val = t[i + 1]; return true; }
    return false;
}
inline bool hdr_get_u64(const std::vector<std::string> &t, const char *key,
                        uint64_t &v) {
    std::string s;
    if (!hdr_get(t, key, s)) return false;
    try { v = std::stoull(s); } catch (...) { return false; }
    return true;
}

// ---------------------------------------------------------------- files
inline bool write_file_atomic(const std::string &path,
                              const std::string &data) {
    std::string tmp = path + ".tmp";
    int fd = open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return false;
    bool ok = write_full(fd, data.data(), data.size());
    if (fsync(fd) != 0) ok = false;
    close(fd);
    if (!ok) { unlink(tmp.c_str()); return false; }
    if (rename(tmp.c_str(), path.c_str()) != 0) {
        unlink(tmp.c_str()); return false;
    }
    return true;
}
inline bool read_file(const std::string &path, std::string &out) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) return false;
    char buf[1 << 16];
    for (;;) {
        ssize_t k = read(fd, buf, sizeof(buf));
        if (k > 0) out.append(buf, (size_t)k);
        else if (k == 0) break;
        else if (errno == EINTR) continue;
        else { close(fd); return false; }
    }
    close(fd);
    return true;
}
inline uint64_t file_size(const std::string &path) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    return (uint64_t)st.st_size;
}

// ---------------------------------------------------------------- sha256
// Compact FIPS 180-4 implementation, output as 32 raw bytes.
struct Sha256 {
    uint32_t h[8];
    uint8_t buf[64];
    size_t blen = 0;
    uint64_t total = 0;
    static const uint32_t K[64];
    static uint32_t rotr(uint32_t x, uint32_t n) {
        return (x >> n) | (x << (32 - n));
    }
    Sha256() {
        static const uint32_t iv[8] = {
            0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
            0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
        memcpy(h, iv, sizeof(iv));
    }
    void block(const uint8_t *p) {
        uint32_t w[64];
        for (int i = 0; i < 16; ++i)
            w[i] = ((uint32_t)p[i * 4] << 24) |
                   ((uint32_t)p[i * 4 + 1] << 16) |
                   ((uint32_t)p[i * 4 + 2] << 8) |
                   (uint32_t)p[i * 4 + 3];
        for (int i = 16; i < 64; ++i) {
            uint32_t s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^
                          (w[i - 15] >> 3);
            uint32_t s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^
                          (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }
        uint32_t a = h[0], b = h[1], c = h[2], d = h[3], e = h[4],
                 f = h[5], g = h[6], hh = h[7];
        for (int i = 0; i < 64; ++i) {
            uint32_t S1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
            uint32_t ch = (e & f) ^ (~e & g);
            uint32_t t1 = hh + S1 + ch + K[i] + w[i];
            uint32_t S0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
            uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
            uint32_t t2 = S0 + maj;
            hh = g; g = f; f = e; e = d + t1; d = c; c = b; b = a;
            a = t1 + t2;
        }
        h[0] += a; h[1] += b; h[2] += c; h[3] += d;
        h[4] += e; h[5] += f; h[6] += g; h[7] += hh;
    }
    void update(const void *p, size_t n) {
        const uint8_t *b = (const uint8_t *)p;
        total += n;
        if (blen) {
            size_t take = std::min(n, 64 - blen);
            memcpy(buf + blen, b, take);
            blen += take; b += take; n -= take;
            if (blen == 64) { block(buf); blen = 0; }
        }
        while (n >= 64) { block(b); b += 64; n -= 64; }
        if (n) { memcpy(buf, b, n); blen = n; }
    }
    void finish(uint8_t out[32]) {
        uint64_t bits = total * 8;
        uint8_t pad = 0x80;
        update(&pad, 1);
        uint8_t zero = 0;
        while (blen != 56) update(&zero, 1);
        uint8_t len[8];
        for (int i = 0; i < 8; ++i)
            len[i] = (uint8_t)(bits >> (56 - i * 8));
        update(len, 8);
        for (int i = 0; i < 8; ++i)
            for (int j = 0; j < 4; ++j)
                out[i * 4 + j] = (uint8_t)(h[i] >> (24 - j * 8));
    }
    static std::string hex(const uint8_t d[32]) {
        static const char *hx = "0123456789abcdef";
        std::string s; s.resize(64);
        for (int i = 0; i < 32; ++i) {
            s[i * 2] = hx[d[i] >> 4];
            s[i * 2 + 1] = hx[d[i] & 15];
        }
        return s;
    }
};
inline const uint32_t Sha256::K[64] = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b,
    0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01,
    0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7,
    0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc,
    0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152,
    0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
    0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
    0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08,
    0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f,
    0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
    0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};
inline std::string sha256_hex(const std::string &in) {
    Sha256 c; c.update(in.data(), in.size());
    uint8_t d[32]; c.finish(d); return Sha256::hex(d);
}

// ---------------------------------------------------------------- prng
// xorshift64* — deterministic incompressible-looking payload generator.
struct Rng {
    uint64_t s;
    explicit Rng(uint64_t seed) : s(seed ? seed : 0x9e3779b97f4a7c15ULL) {}
    uint64_t next() {
        uint64_t x = s;
        x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
        s = x;
        return x * 0x2545F4914F6CDD1DULL;
    }
    void fill(void *p, size_t n) {
        uint8_t *b = (uint8_t *)p;
        while (n >= 8) {
            uint64_t v = next();
            memcpy(b, &v, 8); b += 8; n -= 8;
        }
        if (n) {
            uint64_t v = next();
            memcpy(b, &v, n);
        }
    }
};

// ---------------------------------------------------------------- codec
// Little-endian fixed-width integer append/read helpers.
inline void put_u16(std::string &s, uint16_t v) {
    s.push_back((char)(v & 255)); s.push_back((char)(v >> 8));
}
inline void put_u32(std::string &s, uint32_t v) {
    for (int i = 0; i < 4; ++i) s.push_back((char)(v >> (i * 8)));
}
inline void put_u64(std::string &s, uint64_t v) {
    for (int i = 0; i < 8; ++i) s.push_back((char)(v >> (i * 8)));
}
inline uint16_t get_u16(const std::string &s, size_t &o) {
    uint16_t v = (uint8_t)s[o] | ((uint16_t)(uint8_t)s[o + 1] << 8);
    o += 2; return v;
}
inline uint32_t get_u32(const std::string &s, size_t &o) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) v |= (uint32_t)(uint8_t)s[o + i] << (i * 8);
    o += 4; return v;
}
inline uint64_t get_u64(const std::string &s, size_t &o) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= (uint64_t)(uint8_t)s[o + i] << (i * 8);
    o += 8; return v;
}

// ---------------------------------------------------------------- model
constexpr uint32_t MAX_ITEMS = 512;
constexpr uint32_t MAX_VALUE = 4096;
constexpr uint64_t NO_BATCH = 0; // cursor value meaning "nothing yet"

// One replacement inside a batch. Empty value means withdraw (delete).
struct Op {
    uint32_t id = 0;
    std::string value; // <= 4 KiB; empty = DELETE
};

// A published batch, in publication order.
struct Batch {
    uint64_t seq = 0;
    int64_t ts_ms = 0;
    std::vector<Op> ops;
    // Wire/persistence frame:
    //   u64 seq | u64 ts | u32 n | n * (u32 id | u32 len | bytes)
    std::string encode() const {
        std::string s;
        put_u64(s, seq); put_u64(s, (uint64_t)ts_ms);
        put_u32(s, (uint32_t)ops.size());
        for (const Op &op : ops) {
            put_u32(s, op.id);
            put_u32(s, (uint32_t)op.value.size());
            s.append(op.value);
        }
        return s;
    }
    static bool decode(const std::string &s, size_t &o, Batch &b) {
        if (s.size() - o < 20) return false;
        b.seq = get_u64(s, o);
        b.ts_ms = (int64_t)get_u64(s, o);
        uint32_t n = get_u32(s, o);
        b.ops.resize(n);
        for (uint32_t i = 0; i < n; ++i) {
            if (s.size() - o < 8) return false;
            b.ops[i].id = get_u32(s, o);
            uint32_t len = get_u32(s, o);
            if (s.size() - o < len || b.ops[i].id >= MAX_ITEMS ||
                len > MAX_VALUE)
                return false;
            b.ops[i].value.assign(s, o, len);
            o += len;
        }
        return true;
    }
};

// Full-board snapshot (logical length 512 * 4 KiB at full scale).
// Frame: u32 n | n * (u32 id | u32 len | bytes); ids ascending.
struct Snapshot {
    std::vector<Op> items;
    std::string encode() const {
        std::string s;
        put_u32(s, (uint32_t)items.size());
        for (const Op &op : items) {
            put_u32(s, op.id);
            put_u32(s, (uint32_t)op.value.size());
            s.append(op.value);
        }
        return s;
    }
    static bool decode(const std::string &s, Snapshot &out) {
        size_t o = 0;
        if (s.size() < 4) return false;
        uint32_t n = get_u32(s, o);
        out.items.resize(n);
        uint32_t prev = UINT32_MAX;
        for (uint32_t i = 0; i < n; ++i) {
            if (s.size() - o < 8) return false;
            out.items[i].id = get_u32(s, o);
            uint32_t len = get_u32(s, o);
            if (out.items[i].id >= MAX_ITEMS || len > MAX_VALUE ||
                s.size() - o < len || (i && out.items[i].id <= prev))
                return false;
            prev = out.items[i].id;
            out.items[i].value.assign(s, o, len);
            o += len;
        }
        return o == s.size();
    }
};

// Hash of the whole board: hash every present slot in id order.
inline std::string board_hash(
        const std::vector<std::string> &board) {
    Sha256 c;
    uint32_t n = (uint32_t)board.size();
    c.update(&n, 4);
    for (uint32_t id = 0; id < n; ++id) {
        if (board[id].empty()) continue; // absent/withdrawn slot
        c.update(&id, 4);
        uint32_t len = (uint32_t)board[id].size();
        c.update(&len, 4);
        c.update(board[id].data(), board[id].size());
    }
    uint8_t d[32]; c.finish(d);
    return Sha256::hex(d);
}

// Deterministic editing trajectory shared by the editor, the seed tool and
// the reference-board builder, so all three agree byte for byte.
//   batch seq:  n ops, slot id = (seq*7 + k) % MAX_ITEMS
//   value bytes: xorshift(seed ^ seq*1000003 ^ k*7919 ^ 0x51ED)
inline Batch make_batch(uint64_t seq, int64_t ts_ms, uint32_t n,
                        uint32_t vlen, uint64_t seed) {
    Batch b;
    b.seq = seq;
    b.ts_ms = ts_ms;
    b.ops.reserve(n);
    for (uint32_t k = 0; k < n; ++k) {
        Op op;
        op.id = (uint32_t)((seq * 7 + k) % MAX_ITEMS);
        op.value.resize(vlen);
        Rng r(seed ^ (seq * 1000003ULL) ^ (k * 7919ULL) ^ 0x51EDULL);
        if (vlen) r.fill(&op.value[0], vlen);
        b.ops.push_back(std::move(op));
    }
    return b;
}

// The DEMO batch used to prove replacement + withdrawal on one trajectory.
inline Batch make_demo_batch(uint64_t seq, int64_t ts_ms) {
    Batch b;
    b.seq = seq;
    b.ts_ms = ts_ms;
    for (uint32_t k = 500; k < 508; ++k) {
        Op op; op.id = k; op.value = "demo-line-" + std::to_string(k);
        b.ops.push_back(std::move(op));
    }
    Op del; del.id = 503; del.value.clear(); // withdraw this slot
    b.ops.push_back(std::move(del));
    return b;
}

} // namespace sub
