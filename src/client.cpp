#include "kestrel/client.h"

#include <sys/socket.h>
#include <sys/time.h>

#include <chrono>
#include <stdexcept>
#include <random>
#include <thread>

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

ProduceResult Client::produceIdempotent(const std::string& topic, uint32_t partition, const std::vector<Record>& records,
                                        int16_t acks, uint64_t producerId, uint32_t sequence) {
    ByteWriter w = begin(ApiKey::Produce);
    w.str(topic);
    w.i32(static_cast<int32_t>(partition));
    w.u16(static_cast<uint16_t>(acks));
    w.u32(static_cast<uint32_t>(records.size()));
    for (const auto& rec : records) {
        w.bytes(rec.key);
        w.bytes(rec.value);
    }
    w.u64(producerId);
    w.u32(sequence);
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
                                                     const std::vector<ReplicaFetchPartition>& partitions,
                                                     uint64_t epoch, uint8_t flags) {
    ByteWriter w = begin(ApiKey::ReplicaFetch);
    w.u32(replicaId);
    w.u64(epoch);
    w.u8(flags);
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
        const uint32_t m = r.u32();
        for (uint32_t i = 0; i < m; ++i) {
            Partition::ProducerEntry pe;
            pe.producerId = r.u64();
            pe.sequence = r.u32();
            pe.baseOffset = r.u64();
            pe.lastOffset = r.u64();
            res.producers.push_back(pe);
        }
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

VoteResult Client::vote(uint32_t candidateId, uint64_t epoch, uint64_t lastEpoch,
                        const std::vector<PartitionLogEnd>& ends) {
    ByteWriter w = begin(ApiKey::Vote);
    w.u32(candidateId);
    w.u64(epoch);
    w.u64(lastEpoch);
    w.u32(static_cast<uint32_t>(ends.size()));
    for (const auto& e : ends) {
        w.str(e.topic);
        w.u32(e.partition);
        w.u64(e.logEnd);
    }
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    VoteResult out;
    out.epoch = r.u64();
    out.granted = r.u8() != 0;
    return out;
}

uint64_t Client::heartbeat(uint32_t leaderId, uint64_t epoch, const std::string& host, uint16_t port) {
    ByteWriter w = begin(ApiKey::Heartbeat);
    w.u32(leaderId);
    w.u64(epoch);
    w.str(host);
    w.u16(port);
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    return r.u64();
}

LeaderInfoResult Client::leaderInfo() {
    ByteWriter w = begin(ApiKey::LeaderInfo);
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    LeaderInfoResult out;
    out.epoch = r.u64();
    out.leaderId = r.u32();
    out.host = r.str();
    out.port = r.u16();
    out.lastEpoch = r.u64();
    out.role = r.u8();
    return out;
}

std::vector<PartitionEpochs> Client::leaderEpochs(const std::vector<std::pair<std::string, uint32_t>>& partitions) {
    ByteWriter w = begin(ApiKey::LeaderEpochs);
    w.u32(static_cast<uint32_t>(partitions.size()));
    for (const auto& [t, p] : partitions) {
        w.str(t);
        w.u32(p);
    }
    const auto resp = call(w);
    ByteReader r(resp);
    r.skip(kResponseHeaderBytes);
    std::vector<PartitionEpochs> out(r.u32());
    for (auto& pe : out) {
        pe.error = static_cast<ErrorCode>(r.u16());
        pe.logEnd = r.u64();
        const uint32_t m = r.u32();
        for (uint32_t i = 0; i < m; ++i) {
            const uint64_t e = r.u64();
            pe.epochs.emplace_back(e, r.u64());
        }
    }
    return out;
}

// ------------------------------------------------------------------ ClusterClient

ClusterClient::ClusterClient(std::vector<std::pair<std::string, uint16_t>> brokers, int requestTimeoutMs,
                             int retryDeadlineMs)
    : brokers_(std::move(brokers)), requestTimeoutMs_(requestTimeoutMs), retryDeadlineMs_(retryDeadlineMs) {
    std::random_device rd;
    producerId_ = (static_cast<uint64_t>(rd()) << 32) ^ rd() ^
                  static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
}

void ClusterClient::discover() {
    leader_.reset();
    for (const auto& [host, port] : brokers_) {
        try {
            Client c(host, port, 500);
            const LeaderInfoResult info = c.leaderInfo();
            if (info.leaderId == kNoLeader) continue;
            if (info.role == 2) {  // asked the leader itself
                leader_ = std::make_unique<Client>(host, port, requestTimeoutMs_);
            } else {
                leader_ = std::make_unique<Client>(info.host, info.port, requestTimeoutMs_);
                if (leader_->leaderInfo().role != 2) {  // stale hint
                    leader_.reset();
                    continue;
                }
            }
            if (info.leaderId != leaderId_) ++leaderChanges_;
            leaderId_ = info.leaderId;
            return;
        } catch (const std::exception&) {
        }
    }
    throw std::runtime_error("no leader available");
}

template <typename F>
auto ClusterClient::withLeader(F&& fn) -> decltype(fn(std::declval<Client&>())) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(retryDeadlineMs_);
    while (true) {
        try {
            if (!leader_) discover();
            return fn(*leader_);
        } catch (const KafkaError& e) {
            const bool retriable = e.code() == ErrorCode::NotLeader || e.code() == ErrorCode::FencedLeaderEpoch ||
                                   e.code() == ErrorCode::RequestTimedOut || e.code() == ErrorCode::NotEnoughReplicas;
            if (!retriable || std::chrono::steady_clock::now() >= deadline) throw;
            leader_.reset();
        } catch (const DecodeError&) {
            throw;
        } catch (const std::exception&) {  // connection refused/reset, socket timeout, no leader yet
            if (std::chrono::steady_clock::now() >= deadline) throw;
            leader_.reset();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
}

void ClusterClient::createTopic(const std::string& topic, uint32_t partitions) {
    withLeader([&](Client& c) {
        try {
            c.createTopic(topic, partitions);
        } catch (const KafkaError& e) {
            if (e.code() != ErrorCode::TopicExists) throw;  // a retry may find it already created
        }
        return 0;
    });
}

ProduceResult ClusterClient::produce(const std::string& topic, int32_t partition, const std::vector<Record>& records,
                                     int16_t acks) {
    if (!idempotent_) return withLeader([&](Client& c) { return c.produce(topic, partition, records, acks); });
    uint32_t p;
    if (partition >= 0) {
        p = static_cast<uint32_t>(partition);
    } else {
        auto it = partitionCounts_.find(topic);
        if (it == partitionCounts_.end()) {
            const auto md = withLeader([&](Client& c) { return c.metadata(); });
            for (const auto& [t, n] : md) partitionCounts_[t] = n;
            it = partitionCounts_.find(topic);
            if (it == partitionCounts_.end()) throw KafkaError(ErrorCode::UnknownTopic, topic);
        }
        const uint32_t n = it->second;
        p = !records.empty() && !records.front().key.empty() ? static_cast<uint32_t>(fnv1a(records.front().key) % n)
                                                             : static_cast<uint32_t>(roundRobin_++ % n);
    }
    uint32_t& seq = nextSeq_[{topic, p}];
    const uint32_t mine = seq;
    // Every retry inside withLeader resends the same (producer id, sequence): the leader, old or
    // new, recognises it and returns the original offset instead of writing a duplicate.
    try {
        ProduceResult res =
            withLeader([&](Client& c) { return c.produceIdempotent(topic, p, records, acks, producerId_, mine); });
        ++seq;
        return res;
    } catch (...) {
        // Unknown outcome: the batch may or may not be stored. Start a new producer id so the next
        // batch is not mistaken for a retry of this one (Kafka bumps the producer epoch likewise).
        producerId_ = producerId_ * 6364136223846793005ull + 1442695040888963407ull;
        nextSeq_.clear();
        throw;
    }
}

FetchResult ClusterClient::fetch(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes) {
    return withLeader([&](Client& c) { return c.fetch(topic, partition, offset, maxBytes); });
}

OffsetsInfo ClusterClient::listOffsets(const std::string& topic, uint32_t partition) {
    return withLeader([&](Client& c) { return c.listOffsets(topic, partition); });
}

}  // namespace kestrel
