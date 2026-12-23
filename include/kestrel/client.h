#pragma once
// Blocking client for the mini Kafka broker. One Client = one TCP connection.
// Not thread-safe: use one Client per thread. Errors are thrown as KafkaError.

#include <cstdint>
#include <memory>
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

struct LeaderInfoResult {
    uint64_t epoch = 0;
    uint32_t leaderId = kNoLeader;
    std::string host;
    uint16_t port = 0;
    uint64_t lastEpoch = 0;
    uint8_t role = 0;  // 0 follower, 1 candidate, 2 leader
};

struct VoteResult {
    uint64_t epoch = 0;
    bool granted = false;
};

struct PartitionLogEnd {
    std::string topic;
    uint32_t partition = 0;
    uint64_t logEnd = 0;
};

struct PartitionEpochs {
    ErrorCode error = ErrorCode::None;
    uint64_t logEnd = 0;
    std::vector<std::pair<uint64_t, uint64_t>> epochs;  // (epoch, start offset)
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
                                                 const std::vector<ReplicaFetchPartition>& partitions,
                                                 uint64_t epoch = 0, uint8_t flags = 0);
    // Leader election (broker to broker)
    VoteResult vote(uint32_t candidateId, uint64_t epoch, uint64_t lastEpoch, const std::vector<PartitionLogEnd>& ends);
    uint64_t heartbeat(uint32_t leaderId, uint64_t epoch, const std::string& host, uint16_t port);
    LeaderInfoResult leaderInfo();
    std::vector<PartitionEpochs> leaderEpochs(const std::vector<std::pair<std::string, uint32_t>>& partitions);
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

// Talks to a replicated cluster: finds the current leader (LeaderInfo), and retries requests
// across leader changes (NotLeader, FencedLeaderEpoch, timeouts, dead connections) until a
// deadline. A produce retried after a timeout may be written twice: delivery is at-least-once.
class ClusterClient {
public:
    ClusterClient(std::vector<std::pair<std::string, uint16_t>> brokers, int requestTimeoutMs = 3000,
                  int retryDeadlineMs = 15000);

    void createTopic(const std::string& topic, uint32_t partitions);
    ProduceResult produce(const std::string& topic, int32_t partition, const std::vector<Record>& records,
                          int16_t acks = kAcksAll);
    FetchResult fetch(const std::string& topic, uint32_t partition, uint64_t offset, uint32_t maxBytes = 1 << 20);
    OffsetsInfo listOffsets(const std::string& topic, uint32_t partition);
    uint32_t leaderId() const { return leaderId_; }
    uint64_t leaderChanges() const { return leaderChanges_; }

private:
    template <typename F>
    auto withLeader(F&& fn) -> decltype(fn(std::declval<Client&>()));
    void discover();

    std::vector<std::pair<std::string, uint16_t>> brokers_;
    int requestTimeoutMs_;
    int retryDeadlineMs_;
    std::unique_ptr<Client> leader_;
    uint32_t leaderId_ = kNoLeader;
    uint64_t leaderChanges_ = 0;
};

}  // namespace kestrel
