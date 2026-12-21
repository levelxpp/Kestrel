#include <cstring>

#include "kestrel/bytes.h"
#include "kestrel/crc32.h"
#include "kestrel/protocol.h"
#include "test_framework.h"

using namespace kestrel;

TEST(crc32_matches_standard_check_value) {
    const char* s = "123456789";
    CHECK_EQ(crc32(s, std::strlen(s)), 0xCBF43926u);
    // Continuing a running checksum gives the same result as one pass.
    const uint32_t part = crc32(s, 4);
    CHECK_EQ(crc32(s + 4, 5, part), 0xCBF43926u);
}

TEST(writer_is_big_endian) {
    ByteWriter w;
    w.u32(0x01020304);
    const auto& b = w.buffer();
    CHECK_EQ(b.size(), 4u);
    CHECK(b[0] == 1 && b[1] == 2 && b[2] == 3 && b[3] == 4);
}

TEST(bytes_roundtrip_all_types) {
    ByteWriter w;
    w.u8(7);
    w.u16(65000);
    w.u32(4000000000u);
    w.u64(0x0123456789ABCDEFull);
    w.i32(-42);
    w.i64(-1234567890123ll);
    w.str("topic-1");
    const std::string binary("a\0b\xff", 4);  // embedded NUL and high byte
    w.bytes(binary);

    ByteReader r(w.buffer());
    CHECK_EQ(r.u8(), 7);
    CHECK_EQ(r.u16(), 65000);
    CHECK_EQ(r.u32(), 4000000000u);
    CHECK_EQ(r.u64(), 0x0123456789ABCDEFull);
    CHECK_EQ(r.i32(), -42);
    CHECK_EQ(r.i64(), -1234567890123ll);
    CHECK_EQ(r.str(), std::string("topic-1"));
    CHECK(r.bytes() == binary);
    CHECK_EQ(r.remaining(), 0u);
}

TEST(reader_throws_on_truncated_input) {
    ByteWriter w;
    w.u16(10);  // claims a 10-byte string but provides none
    ByteReader r(w.buffer());
    CHECK_THROWS(r.str(), DecodeError);

    std::vector<uint8_t> three = {1, 2, 3};
    ByteReader r2(three);
    CHECK_THROWS(r2.u32(), DecodeError);
}

TEST(fnv1a_is_stable) {
    // Known FNV-1a 64-bit values: partitioning must not change between builds.
    CHECK_EQ(fnv1a(""), 0xcbf29ce484222325ull);
    CHECK_EQ(fnv1a("a"), 0xaf63dc4c8601ec8cull);
}
