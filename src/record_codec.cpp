#include "kestrel/record_codec.h"

#include "kestrel/crc32.h"

namespace kestrel {

RecordHeader parseRecordHeader(const uint8_t* p) {
    ByteReader r(p, kRecordHeaderBytes);
    RecordHeader h;
    h.offset = r.u64();
    h.bodyLen = r.u32();
    h.crc = r.u32();
    return h;
}

void encodeRecord(ByteWriter& w, uint64_t offset, int64_t timestamp, std::string_view key, std::string_view value) {
    const size_t start = w.size();
    const auto bodyLen = static_cast<uint32_t>(16 + key.size() + value.size());
    w.u64(offset);
    w.u32(bodyLen);
    w.u32(0);  // CRC placeholder
    const size_t bodyStart = w.size();
    w.i64(timestamp);
    w.bytes(key);
    w.bytes(value);
    w.patchU32(start + 12, crc32(w.buffer().data() + bodyStart, bodyLen));
}

bool validateBody(const uint8_t* body, uint32_t bodyLen, uint32_t crc, int64_t* timestampOut) {
    if (bodyLen < kMinBodyBytes || bodyLen > kMaxBodyBytes) return false;
    if (crc32(body, bodyLen) != crc) return false;
    try {
        ByteReader r(body, bodyLen);
        const int64_t ts = r.i64();
        r.skip(r.u32());  // key
        const uint32_t vlen = r.u32();
        if (vlen != r.remaining()) return false;
        if (timestampOut) *timestampOut = ts;
        return true;
    } catch (const DecodeError&) {
        return false;
    }
}

void decodeRecords(const uint8_t* data, size_t n, std::vector<StoredRecord>& out, bool verifyCrc) {
    size_t pos = 0;
    while (pos < n) {
        if (n - pos < kRecordHeaderBytes) throw DecodeError("truncated record header");
        const RecordHeader h = parseRecordHeader(data + pos);
        if (h.bodyLen < kMinBodyBytes || n - pos - kRecordHeaderBytes < h.bodyLen) {
            throw DecodeError("truncated record body");
        }
        const uint8_t* body = data + pos + kRecordHeaderBytes;
        if (verifyCrc && !validateBody(body, h.bodyLen, h.crc, nullptr)) {
            throw DecodeError("record " + std::to_string(h.offset) + " failed CRC check");
        }
        ByteReader r(body, h.bodyLen);
        StoredRecord rec;
        rec.offset = h.offset;
        rec.timestamp = r.i64();
        rec.key = r.bytes();
        rec.value = r.bytes();
        out.push_back(std::move(rec));
        pos += kRecordHeaderBytes + h.bodyLen;
    }
}

}  // namespace kestrel
