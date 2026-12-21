#pragma once
// On-disk record format. The same bytes are sent over the network in Fetch responses,
// which is what makes zero-copy (sendfile) possible: the broker never re-encodes records.
//
//   [u64 offset][u32 bodyLen][u32 crc32(body)]
//   body = [i64 timestamp][u32 keyLen][key][u32 valueLen][value]

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

#include "kestrel/bytes.h"
#include "kestrel/protocol.h"
#include "kestrel/record.h"

namespace kestrel {

constexpr size_t kRecordHeaderBytes = 16;
constexpr uint32_t kMinBodyBytes = 16;
constexpr uint32_t kMaxBodyBytes = kMaxRecordBytes + 16;

struct RecordHeader {
    uint64_t offset = 0;
    uint32_t bodyLen = 0;
    uint32_t crc = 0;
};

RecordHeader parseRecordHeader(const uint8_t* p);

// Appends one encoded record to `w`.
void encodeRecord(ByteWriter& w, uint64_t offset, int64_t timestamp, std::string_view key, std::string_view value);

// Checks CRC and internal lengths of a record body. On success stores the timestamp.
bool validateBody(const uint8_t* body, uint32_t bodyLen, uint32_t crc, int64_t* timestampOut);

// Decodes a sequence of complete records. Throws DecodeError on malformed data or a CRC mismatch.
void decodeRecords(const uint8_t* data, size_t n, std::vector<StoredRecord>& out, bool verifyCrc = true);

}  // namespace kestrel
