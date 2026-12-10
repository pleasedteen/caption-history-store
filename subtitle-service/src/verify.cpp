// verify.cpp — content and ordering checks for the acceptance report.
//
// verify board EXPECTED ACTUAL
//   Parse two terminal-style DUMPs; compare board hash, every slot hash and
//   lengths. Prints each mismatch and exits non-zero on failure.
//
// verify seq EVENTS [from..to]
//   Parse APPLIED seq=N lines; assert one of each sequence in order, no
//   duplicates, no gaps within the observed range.
#include "common.h"
#include <map>

using namespace sub;

struct Dump {
    std::map<std::string, std::string> kv;
    std::map<uint32_t, std::pair<uint32_t, std::string>> items; // id -> len,hash
    bool parse(const std::string &path) {
        std::string data;
        if (!read_file(path, data)) return false;
        size_t o = 0;
        while (o < data.size()) {
            size_t e = data.find('\n', o);
            if (e == std::string::npos) e = data.size();
            std::string line = data.substr(o, e - o);
            o = e + 1;
            if (line == "END" || line.empty()) continue;
            auto t = tokenize(line);
            if (t.empty()) continue;
            if (t[0] == "ITEM" && t.size() >= 6) {
                uint32_t id = (uint32_t)atoi(t[1].c_str());
                uint32_t len = (uint32_t)atoi(t[3].c_str());
                items[id] = {len, t[5]};            } else if (t.size() >= 2) {
                kv[t[0]] = t[1];
            }
        }
        return true;
    }
};

static int verify_board(int, char **argv) {
    Dump a, b;
    if (!a.parse(argv[2]) || !b.parse(argv[3])) {
        printf("BOARD FAIL cannot read dumps\n"); return 1;
    }
    int fails = 0;
    if (a.kv["HASH"] != b.kv["HASH"]) {
        printf("BOARD FAIL hash expected=%s actual=%s\n",
               a.kv["HASH"].c_str(), b.kv["HASH"].c_str());
        ++fails;
    } else {
        printf("BOARD OK hash=%s slots=%zu\n", a.kv["HASH"].c_str(),
               a.items.size());
    }
    if (a.items.size() != b.items.size()) {
        printf("BOARD FAIL slot count %zu vs %zu\n", a.items.size(),
               b.items.size());
        ++fails;
    }
    for (auto &kv : a.items) {
        auto it = b.items.find(kv.first);
        if (it == b.items.end()) {
            printf("BOARD FAIL slot %u missing in actual\n", kv.first);
            ++fails;
        } else if (it->second != kv.second) {
            printf("BOARD FAIL slot %u len/hash mismatch\n", kv.first);
            ++fails;
        }
    }
    for (auto &kv : b.items)
        if (!a.items.count(kv.first)) {
            printf("BOARD FAIL slot %u unexpected in actual\n", kv.first);
            ++fails;
        }
    printf("BOARD %s mismatches=%d expected_slots=%zu actual_slots=%zu\n",
           fails ? "FAIL" : "PASS", fails, a.items.size(), b.items.size());
    return fails ? 1 : 0;
}

static int verify_seq(int argc, char **argv) {
    std::string data;
    if (!read_file(argv[2], data)) { printf("SEQ FAIL no events\n"); return 1; }
    std::vector<uint64_t> seqs;
    size_t o = 0;
    while (o < data.size()) {
        size_t e = data.find('\n', o);
        if (e == std::string::npos) e = data.size();
        std::string line = data.substr(o, e - o);
        o = e + 1;
        if (line.rfind("APPLIED seq=", 0) == 0) {
            auto t = tokenize(line);
            for (auto &kv2 : t)
                if (kv2.rfind("seq=", 0) == 0)
                    seqs.push_back(strtoull(kv2.c_str() + 4, nullptr, 10));
        }
    }
    int fails = 0;
    // Strict adjacency within every contiguous run; a jump marks an
    // approved snapshot skip, which is legal only when explicitly expected.
    bool expect_jump = argc >= 4 &&
                       std::string(argv[3]) == "--allow-snapshot-jump";
    std::vector<std::pair<uint64_t, uint64_t>> runs;
    uint64_t run_lo = seqs.empty() ? 0 : seqs.front();
    for (size_t i = 1; i < seqs.size(); ++i) {
        if (seqs[i] == seqs[i - 1] + 1) continue;
        runs.push_back({run_lo, seqs[i - 1]});
        if (expect_jump && seqs[i] > seqs[i - 1] + 1) {
            printf("SEQ OK snapshot skip %llu -> %llu\n",
                   (unsigned long long)seqs[i - 1],
                   (unsigned long long)seqs[i]);
        } else {
            printf("SEQ FAIL between #%zu: %llu -> %llu\n", i,
                   (unsigned long long)seqs[i - 1],
                   (unsigned long long)seqs[i]);
            ++fails;
        }
        run_lo = seqs[i];
    }
    if (!seqs.empty()) runs.push_back({run_lo, seqs.back()});
    // optional requested coverage across (possibly split) runs
    int argi = expect_jump ? 4 : 3;
    uint64_t lo = seqs.empty() ? 0 : seqs.front();
    uint64_t hi = seqs.empty() ? 0 : seqs.back();
    if (argc > argi) {
        std::string rng = argv[argi];
        size_t dd = rng.find("..");
        uint64_t from = strtoull(rng.substr(0, dd).c_str(), nullptr, 10);
        uint64_t to = strtoull(rng.substr(dd + 2).c_str(), nullptr, 10);
        std::map<uint64_t, int> have;
        for (uint64_t s : seqs) have[s]++;
        for (uint64_t s = from; s <= to; ++s) {
            if (have[s] != 1) {
                printf("SEQ FAIL seq %llu present=%d\n",
                       (unsigned long long)s, have[s]);
                ++fails;
            }
        }
        lo = from; hi = to;
    }
    std::string runs_s;
    for (auto &r : runs)
        runs_s += std::to_string(r.first) + ".." +
                  std::to_string(r.second) + " ";
    printf("SEQ %s applied=%zu runs=[%s] check_range=%llu..%llu\n",
           fails ? "FAIL" : "PASS", seqs.size(), runs_s.c_str(),
           (unsigned long long)lo, (unsigned long long)hi);
    return fails ? 1 : 0;
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: verify board EXPECTED ACTUAL |"
                        " verify seq EVENTS [from..to]\n");
        return 2;
    }
    if (std::string(argv[1]) == "board") return verify_board(argc, argv);
    if (std::string(argv[1]) == "seq") return verify_seq(argc, argv);
    return 2;
}
