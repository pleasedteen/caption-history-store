// seed.cpp — synthesize a legacy library data dir with a middle history hole
// and a small snapshot, so both terminals' cursors land *after* the hole and
// the service holds success receipts (a tip) past the missing range.
//
// Writes directly to <dir>/wal.log, <dir>/snap.bin and <dir>/cursors/t<id>
// in the same on-disk formats service.cpp uses.
//
//   seed --dir D --tip N --snap-base S --gap-from A --gap-to B
//        --cursor1 C1 --cursor2 C2 --seed HEX [--ops 32] [--len 4096]
//
// Meaning: batches 1..A-1 and B+1..N exist; A..B are missing. The snapshot
// materialises the board at S (so WAL then holds S+1..A-1 and B+1..N). Both
// cursors are set to C so neither has seen A..B yet.
#include "common.h"

namespace sub {

static const uint32_t WAL_MAGIC  = 0x53554257;
static const uint32_t SNAP_MAGIC = 0x53554253;
static const uint32_t CURS_MAGIC = 0x53554243;
static const uint8_t  MODE_NORMAL = 0;

} // namespace sub

using namespace sub;

int main(int argc, char **argv) {
    std::string dir;
    uint64_t tip = 0, snap_base = 0, gap_from = 0, gap_to = 0;
    uint64_t cur1 = 0, cur2 = 0, seed = 0xC0FFEE;
    uint32_t ops = 32, vlen = 4096;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--dir") dir = v;
        else if (k == "--tip") tip = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--snap-base") snap_base = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--gap-from") gap_from = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--gap-to") gap_to = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--cursor1") cur1 = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--cursor2") cur2 = strtoull(v.c_str(), nullptr, 10);
        else if (k == "--seed") seed = strtoull(v.c_str(), nullptr, 0);
        else if (k == "--ops") ops = (uint32_t)atoi(v.c_str());
        else if (k == "--len") vlen = (uint32_t)atoi(v.c_str());
    }
    if (dir.empty() || !tip) {
        fprintf(stderr, "usage: seed --dir D --tip N --snap-base S "
                        "--gap-from A --gap-to B --cursor1 C1 --cursor2 C2 "
                        "[--seed HEX] [--ops n] [--len n]\n");
        return 2;
    }
    mkdir(dir.c_str(), 0755);
    // Best-effort create parents (single level is enough for harness layouts).
    {
        size_t slash = dir.find_last_of('/');
        if (slash != std::string::npos) mkdir(dir.substr(0, slash).c_str(), 0755);
        mkdir(dir.c_str(), 0755);
    }
    std::string cdir = dir + "/cursors";
    mkdir(cdir.c_str(), 0755);

    // Board materialised at snap_base from the real trajectory.
    std::vector<std::string> board(MAX_ITEMS);
    std::vector<Batch> all;
    auto apply = [&](const Batch &b) {
        for (const Op &op : b.ops) board[op.id] = op.value;
    };
    for (uint64_t s = 1; s <= snap_base; ++s) {
        Batch b = make_batch(s, 0, ops, vlen, seed);
        apply(b);
        // keep only if inside a retained (non-gap) range or above gap
        bool missing = (s >= gap_from && s <= gap_to);
        if (!missing) all.push_back(std::move(b));
    }
    // snapshot (a snap_base of 0 means "no snapshot": the WAL starts at 1)
    if (snap_base > 0) {
        Snapshot snap;
        for (uint32_t id = 0; id < MAX_ITEMS; ++id)
            if (!board[id].empty()) snap.items.push_back({id, board[id]});
        std::string sdata;
        put_u32(sdata, SNAP_MAGIC); put_u64(sdata, snap_base);
        sdata += snap.encode();
        write_file_atomic(dir + "/snap.bin", sdata);
    }

    // WAL: retained batches newer than snap_base, skipping the gap, in order
    for (uint64_t s = snap_base + 1; s <= tip; ++s) {
        if (s >= gap_from && s <= gap_to) continue;
        all.push_back(make_batch(s, 0, ops, vlen, seed));
    }
    std::string wal; put_u32(wal, WAL_MAGIC);
    for (Batch &b : all) {
        std::string f = b.encode();
        put_u32(wal, (uint32_t)f.size());
        wal += f;
    }
    write_file_atomic(dir + "/wal.log", wal);

    auto cursor = [&](uint32_t t, uint64_t c) {
        std::string s;
        put_u32(s, CURS_MAGIC); put_u64(s, c);
        s.push_back((char)MODE_NORMAL); put_u64(s, NO_BATCH);
        put_u64(s, (uint64_t)now_ms());
        write_file_atomic(cdir + "/t" + std::to_string(t), s);
    };
    cursor(1, cur1);
    cursor(2, cur2);

    uint64_t missing = (gap_from && gap_to >= gap_from)
                           ? (gap_to - gap_from + 1) : 0;
    printf("seeded %s: tip=%llu snap_base=%llu retained=%zu "
           "gap=%llu..%llu (%llu missing) cursor1=%llu cursor2=%llu\n",
           dir.c_str(), (unsigned long long)tip,
           (unsigned long long)snap_base, all.size(),
           (unsigned long long)gap_from, (unsigned long long)gap_to,
           (unsigned long long)missing, (unsigned long long)cur1,
           (unsigned long long)cur2);
    return 0;
}
