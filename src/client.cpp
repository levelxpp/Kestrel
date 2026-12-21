#include "kestrel/client.h"

#include <sys/socket.h>
#include <sys/time.h>

#include <stdexcept>

#include "kestrel/net.h"
#include "kestrel/record_codec.h"

namespace kestrel {
namespace {
constexpr size_t kResponseHeaderBytes = 6;  // correlationId(4) + errorCode(2)
}

Client::Client(const std::string& host, uint16_t port, int timeoutMs) : fd_(net::connectTcp(host, port)) {
    net::setNoDelay(fd_.get());
    if (timeoutMs > 0) {
        timeval tv{};
        tv.tv_sec = timeoutMs / 1000;
        tv.tv_usec = (timeoutMs % 1000) * 1000;
        ::setsockopt(fd_.get(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        ::setsockopt(fd_.get(), SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
}

ByteWriter Client::begin(ApiKey api) {
    ByteWriter w;
    w.u16(static_cast<uint16_t>(api));
    w.u32(++correlationId_);
    return w;
}

std::vector<uint8_t> Client::call(const ByteWriter& request) {
    net::writeFrame(fd_.get(), request.buffer());
    std::vector<uint8_t> resp;
    if (!net::readFrame(fd_.get(), resp)) throw std::runtime_error("broker closed the connection");

    ByteReader r(resp);
    if (r.u32() != correlationId_) throw std::runtime_error("correlation id mismatch");
    const auto code = static_cast<ErrorCode>(r.u16());
    if (code != ErrorCode::None) {
        std::string msg = r.remaining() >= 2 ? r.str() : "";
        throw KafkaError(code, msg);
    }
    return resp;
}

void Client::createTopic(const std::string& topic, uint32_t partitions) {
    ByteWriter w = begin(ApiKey::CreateTopic);
    w.str(topic);
    w.u32(partitions);
    call(w);
}

ProduceResult Client::produce(const std::string& topic, int32_t partition, const std::vector<Record>& records,
                              int16_t acks) {
    ByteWriter w = begin(ApiKey::Produce);
    w.str(topic);
    w.i32(partition);
    w.u16(static_cast<uint16_t>(acks));
    w.u32(static_cast<uint32_t>(records.size()));
    for (const auto& rec : records) {
        w.bytes(rec.key);
        w.bytes(rec.value);
    }
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    ProduceResult out;
    out.partition = r.u32();
    out.baseOffset = r.u64();
    return out;
}

RawFetchResult Client::fetchRaw(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes) {
    ByteWriter w = begin(ApiKey::Fetch);
    w.str(topic);
    w.u32(partition);
    w.u64(offset);
    w.u32(maxBytes);
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    RawFetchResult out;
    out.highWatermark = r.u64();
    out.logStartOffset = r.u64();
    const uint32_t n = r.u32();
    if (r.remaining() != n) throw DecodeError("fetch response length mismatch");
    const size_t start = r.position();
    out.bytes.assign(resp.begin() + static_cast<std::ptrdiff_t>(start), resp.end());
    return out;
}

FetchResult Client::fetch(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes) {
    RawFetchResult raw = fetchRaw(topic, partition, offset, maxBytes);
    FetchResult out;
    out.highWatermark = raw.highWatermark;
    out.logStartOffset = raw.logStartOffset;
    decodeRecords(raw.bytes.data(), raw.bytes.size(), out.records, /*verifyCrc=*/true);
    return out;
}

std::vector<ReplicaFetchResult> Client::replicaFetch(uint32_t replicaId, uint32_t maxWaitMs,
                                                     uint32_t maxBytesPerPartition,
                                                     const std::vector<ReplicaFetchPartition>& partitions) {
    ByteWriter w = begin(ApiKey::ReplicaFetch);
    w.u32(replicaId);
    w.u32(maxWaitMs);
    w.u32(maxBytesPerPartition);
    w.u32(static_cast<uint32_t>(partitions.size()));
    for (const auto& p : partitions) {
        w.str(p.topic);
        w.u32(p.partition);
        w.u64(p.offset);
        w.u64(p.knownHighWatermark);
    }
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    std::vector<ReplicaFetchResult> out(r.u32());
    for (auto& res : out) {
        res.topic = r.str();
        res.partition = r.u32();
        res.error = static_cast<ErrorCode>(r.u16());
        res.highWatermark = r.u64();
        res.logStartOffset = r.u64();
        const uint32_t n = r.u32();
        const size_t start = r.position();
        r.skip(n);
        res.bytes.assign(resp.begin() + static_cast<std::ptrdiff_t>(start),
                         resp.begin() + static_cast<std::ptrdiff_t>(start + n));
    }
    return out;
}

OffsetsInfo Client::listOffsets(const std::string& topic, uint32_t partition) {
    ByteWriter w = begin(ApiKey::ListOffsets);
    w.str(topic);
    w.u32(partition);
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    OffsetsInfo o;
    o.logStart = r.u64();
    o.highWatermark = r.u64();
    o.logEnd = r.u64();
    return o;
}

void Client::commitOffset(const std::string& group, const std::string& topic, uint32_t partition, uint64_t offset) {
    ByteWriter w = begin(ApiKey::CommitOffset);
    w.str(group);
    w.str(topic);
    w.u32(partition);
    w.u64(offset);
    call(w);
}

std::optional<uint64_t> Client::fetchOffset(const std::string& group, const std::string& topic, uint32_t partition) {
    ByteWriter w = begin(ApiKey::FetchOffset);
    w.str(group);
    w.str(topic);
    w.u32(partition);
    try {
        const auto resp = call(w);
        ByteReader r(resp);
        r.skip(kResponseHeaderBytes);
        return r.u64();
    } catch (const KafkaError& e) {
        if (e.code() == ErrorCode::OffsetNotFound) return std::nullopt;
        throw;
    }
}

std::vector<std::pair<std::string, uint32_t>> Client::metadata() {
    ByteWriter w = begin(ApiKey::Metadata);
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    std::vector<std::pair<std::string, uint32_t>> out;
    const uint32_t n = r.u32();
    for (uint32_t i = 0; i < n; ++i) {
        std::string name = r.str();
        out.emplace_back(std::move(name), r.u32());
    }
    return out;
}

}  // namespace kestrel
