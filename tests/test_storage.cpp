#include <fcntl.h>
#include <unistd.h>

#include <cstdio>
#include <filesystem>
#include <fstream>

#include "kestrel/log_manager.h"
#include "kestrel/offset_store.h"
#include "kestrel/partition.h"
#include "kestrel/protocol.h"
#include "test_framework.h"

using namespace kestrel;
namespace fs = std::filesystem;

namespace {

std::string val(size_t i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "value-%06zu", i);  // fixed 12 bytes
    return buf;
}

// Appends `count` records (one per batch) starting at value index `from`.
void appendN(Partition& p, size_t from, size_t count) {
    for (size_t i = from; i < from + count; ++i) p.append({{"", val(i)}}, 1000 + static_cast<int64_t>(i));
}

// Size of one record with empty key and a 12-byte value: header 16 + ts 8 + klen 4 + vlen 4 + 12.
constexpr size_t kRecSize = 16 + 8 + 4 + 4 + 12;

fs::path onlyLogFile(const fs::path& dir) {
    for (const auto& e : fs::directory_iterator(dir)) {
        if (e.path().extension() == ".log") return e.path();
    }
    return {};
}

}  // namespace

TEST(append_and_read_back) {
    TempDir dir;
    Partition p(dir.path(), {});
    CHECK_EQ(p.logEndOffset(), 0u);
    CHECK_EQ(p.append({{"k1", "hello"}, {"k2", "world"}}, 42), 0u);
    CHECK_EQ(p.append({{"", "third"}}, 43), 2u);
    CHECK_EQ(p.logEndOffset(), 3u);

    auto recs = p.read(0, 1 << 20);
    CHECK_EQ(recs.size(), 3u);
    CHECK_EQ(recs[0].key, std::string("k1"));
    CHECK_EQ(recs[1].value, std::string("world"));
    CHECK_EQ(recs[2].offset, 2u);
    CHECK_EQ(recs[2].timestamp, 43);
    CHECK(p.read(3, 1 << 20).empty());  // reading at the end returns nothing
}

TEST(read_from_middle_uses_sparse_index) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.indexIntervalBytes = 256;  // many index entries
    Partition p(dir.path(), cfg);
    appendN(p, 0, 1000);

    auto recs = p.read(537, 10 * kRecSize);
    CHECK_EQ(recs.size(), 10u);
    for (size_t i = 0; i < recs.size(); ++i) {
        CHECK_EQ(recs[i].offset, 537 + i);
        CHECK_EQ(recs[i].value, val(537 + i));
    }
}

TEST(max_bytes_limits_but_always_returns_one) {
    TempDir dir;
    Partition p(dir.path(), {});
    appendN(p, 0, 50);
    CHECK_EQ(p.read(0, 3 * kRecSize).size(), 3u);
    CHECK_EQ(p.read(0, 1).size(), 1u);  // smaller than one record: still makes progress
}

TEST(segments_roll_and_reads_cross_segments) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.segmentBytes = 4096;
    Partition p(dir.path(), cfg);
    appendN(p, 0, 1000);  // ~44 KB -> about 11 segments
    CHECK(p.segmentCount() > 5);

    auto recs = p.read(0, 1 << 20);
    CHECK_EQ(recs.size(), 1000u);
    for (size_t i = 0; i < recs.size(); ++i) CHECK_EQ(recs[i].offset, i);

    // A read that starts in one segment and must continue into the next.
    auto mid = p.read(90, 40 * kRecSize);
    CHECK_EQ(mid.size(), 40u);
    CHECK_EQ(mid.front().offset, 90u);
    CHECK_EQ(mid.back().offset, 129u);
}

TEST(reopen_preserves_data_and_continues_offsets) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.segmentBytes = 2048;
    {
        Partition p(dir.path(), cfg);
        appendN(p, 0, 300);
    }
    Partition p(dir.path(), cfg);
    CHECK_EQ(p.logEndOffset(), 300u);
    CHECK_EQ(p.recoveredTruncatedBytes(), 0u);
    CHECK_EQ(p.append({{"", "after-restart"}}, 1), 300u);
    auto recs = p.read(298, 1 << 20);
    CHECK_EQ(recs.size(), 3u);
    CHECK_EQ(recs[0].value, val(298));
    CHECK_EQ(recs[2].value, std::string("after-restart"));
}

TEST(recovery_truncates_torn_write) {
    TempDir dir;
    { Partition p(dir.path(), {}); appendN(p, 0, 100); }

    // Simulate a crash in the middle of writing record 100: a partial header + junk.
    const fs::path log = onlyLogFile(dir.path());
    const auto goodSize = fs::file_size(log);
    {
        std::ofstream out(log, std::ios::binary | std::ios::app);
        const char junk[10] = {0, 0, 0, 0, 0, 0, 0, 100, 0, 0};
        out.write(junk, sizeof(junk));
    }

    Partition p(dir.path(), {});
    CHECK_EQ(p.logEndOffset(), 100u);
    CHECK_EQ(p.recoveredTruncatedBytes(), 10u);
    CHECK_EQ(fs::file_size(log), goodSize);
    CHECK_EQ(p.append({{"", "next"}}, 1), 100u);
    CHECK_EQ(p.read(0, 1 << 20).size(), 101u);
}

TEST(recovery_detects_corrupted_record_via_crc) {
    TempDir dir;
    { Partition p(dir.path(), {}); appendN(p, 0, 100); }

    // Flip one byte inside the value of record 50.
    const fs::path log = onlyLogFile(dir.path());
    const off_t pos = static_cast<off_t>(50 * kRecSize + 16 + 8 + 4 + 4 + 3);
    {
        int fd = ::open(log.c_str(), O_RDWR);
        char c = 0;
        CHECK(::pread(fd, &c, 1, pos) == 1);
        c ^= 0x5A;
        CHECK(::pwrite(fd, &c, 1, pos) == 1);
        ::close(fd);
    }

    Partition p(dir.path(), {});
    CHECK_EQ(p.logEndOffset(), 50u);  // everything from the corrupt record onward is dropped
    auto recs = p.read(0, 1 << 20);
    CHECK_EQ(recs.size(), 50u);
    CHECK_EQ(recs.back().value, val(49));
}

TEST(out_of_range_offset_throws) {
    TempDir dir;
    Partition p(dir.path(), {});
    appendN(p, 0, 5);
    bool threw = false;
    try {
        p.read(6, 100);
    } catch (const KafkaError& e) {
        threw = e.code() == ErrorCode::OffsetOutOfRange;
    }
    CHECK(threw);
}

TEST(log_manager_rediscovers_topics_after_restart) {
    TempDir dir;
    {
        LogManager lm(dir.path(), {});
        lm.createTopic("orders", 3);
        lm.partition("orders", 2).append({{"", "x"}, {"", "y"}}, 1);
        CHECK_THROWS(lm.createTopic("orders", 1), KafkaError);
    }
    LogManager lm(dir.path(), {});
    CHECK_EQ(lm.partitionCount("orders"), 3u);
    CHECK_EQ(lm.partition("orders", 2).logEndOffset(), 2u);
    CHECK_EQ(lm.partition("orders", 0).logEndOffset(), 0u);
    CHECK_THROWS(lm.partition("orders", 3), KafkaError);
    CHECK_THROWS(lm.partition("missing", 0), KafkaError);
}

TEST(topic_name_validation) {
    CHECK(isValidName("orders"));
    CHECK(isValidName("user.events_v2-eu"));
    CHECK(!isValidName(""));
    CHECK(!isValidName(".."));
    CHECK(!isValidName("../etc"));
    CHECK(!isValidName("has space"));
    CHECK(!isValidName(std::string(201, 'a')));
}

TEST(offset_store_persists_commits) {
    TempDir dir;
    const fs::path file = dir.path() / "offsets.tsv";
    {
        OffsetStore s(file);
        CHECK(!s.fetch("g1", "orders", 0).has_value());
        s.commit("g1", "orders", 0, 42);
        s.commit("g1", "orders", 1, 7);
        s.commit("g1", "orders", 0, 43);  // overwrite
    }
    OffsetStore s(file);
    CHECK_EQ(*s.fetch("g1", "orders", 0), 43u);
    CHECK_EQ(*s.fetch("g1", "orders", 1), 7u);
    CHECK(!s.fetch("g2", "orders", 0).has_value());
}
