#pragma once
// Blocking client for the mini Kafka broker. One Client = one TCP connection.
// Not thread-safe: use one Client per thread. Errors are thrown as KafkaError.

#include <cstdint>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "kestrel/bytes.h"
#include "kestrel/fd.h"
#include "kestrel/protocol.h"
#include "kestrel/record.h"

namespace kestrel {

struct ProduceResult {
    uint32_t partition = 0;
    uint64_t baseOffset = 0;
};

struct FetchResult {
    uint64_t highWatermark = 0;   // consumers can read up to here
    uint64_t logStartOffset = 0;  // oldest offset still retained
    std::vector<StoredRecord> records;
};

struct RawFetchResult {
    uint64_t highWatermark = 0;
    uint64_t logStartOffset = 0;
    std::vector<uint8_t> bytes;  // records in on-disk format
};

struct ReplicaFetchPartition {
    std::string topic;
    uint32_t partition = 0;
    uint64_t offset = 0;
    uint64_t knownHighWatermark = 0;  // lets the leader answer at once when the HW moves
};

struct ReplicaFetchResult {
    std::string topic;
    uint32_t partition = 0;
    ErrorCode error = ErrorCode::None;
    uint64_t highWatermark = 0;
    uint64_t logStartOffset = 0;
    std::vector<uint8_t> bytes;  // records in on-disk format
};

struct OffsetsInfo {
    uint64_t logStart = 0;
    uint64_t highWatermark = 0;
    uint64_t logEnd = 0;
};

class Client {
public:
    // timeoutMs > 0 sets send/receive timeouts on the socket (a dead broker can't hang us).
    Client(const std::string& host, uint16_t port, int timeoutMs = 0);

    void createTopic(const std::string& topic, uint32_t partitions);
    // partition = -1: by hash of the first record's key, or round-robin if the key is empty.
    // acks = kAcksLeader (1) or kAcksAll (-1).
    ProduceResult produce(const std::string& topic, int32_t partition, const std::vector<Record>& records,
                          int16_t acks = kAcksLeader);
    // Records are CRC-checked on arrival, end to end from the producer's broker to here.
    FetchResult fetch(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes = 1 << 20);
    // Used by followers: one long-polling request for many partitions.
    std::vector<ReplicaFetchResult> replicaFetch(uint32_t replicaId, uint32_t maxWaitMs, uint32_t maxBytesPerPartition,
                                                 const std::vector<ReplicaFetchPartition>& partitions);
    OffsetsInfo listOffsets(const std::string& topic, uint32_t partition);
    void commitOffset(const std::string& group, const std::string& topic, uint32_t partition, uint64_t offset);
    std::optional<uint64_t> fetchOffset(const std::string& group, const std::string& topic, uint32_t partition);
    std::vector<std::pair<std::string, uint32_t>> metadata();

    int socketFd() const { return fd_.get(); }

private:
    ByteWriter begin(ApiKey api);
    // Sends the request, validates the response header, and returns the full response.
    std::vector<uint8_t> call(const ByteWriter& request);
    RawFetchResult fetchRaw(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes);

    Fd fd_;
    uint32_t correlationId_ = 0;
};

}  // namespace kestrel
