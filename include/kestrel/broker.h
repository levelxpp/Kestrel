#pragma once
// The broker ties together storage (LogManager, OffsetStore), networking (epoll Server)
// and two background jobs: retention, and - when running as a follower - replication.
//
// Replication model (leader/follower, pull-based like Kafka):
//   * A follower is started with --leader host:port. Its ReplicaFetcher thread mirrors every
//     topic from the leader, appending the leader's records byte-for-byte (same offsets).
//   * The leader tracks each follower's position. Followers that keep up form the ISR
//     (in-sync replica set); the high watermark is the lowest end offset in the ISR.
//   * Consumers only see records below the HW. acks=all producers wait until the HW passes
//     their batch, and are refused if fewer than minInsyncReplicas are in sync.
//   * Followers reject writes with NotLeader. Failover is manual: restart a follower
//     without --leader to promote it.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "kestrel/bytes.h"
#include "kestrel/log_manager.h"
#include "kestrel/offset_store.h"
#include "kestrel/server.h"

namespace kestrel {

struct BrokerConfig {
    std::string host = "0.0.0.0";
    uint16_t port = 9092;  // 0 = pick a free port (useful in tests)
    std::filesystem::path dataDir = "./data";
    uint32_t brokerId = 0;
    size_t workerThreads = 8;
    PartitionConfig partition;

    // Retention (negative = unlimited)
    int64_t retentionBytes = -1;  // per partition
    int64_t retentionMs = -1;
    int64_t retentionCheckMs = 5000;

    // Leader-side replication settings
    uint32_t minInsyncReplicas = 1;  // required ISR size for acks=all (including the leader)
    int64_t ackTimeoutMs = 5000;     // how long acks=all waits for followers

    // Follower mode: set leaderPort != 0
    std::string leaderHost = "127.0.0.1";
    uint16_t leaderPort = 0;
    uint32_t replicaMaxWaitMs = 500;  // long-poll time of a follower's fetch when there is no new data

    bool isFollower() const { return leaderPort != 0; }
};

class Broker {
public:
    explicit Broker(BrokerConfig config);
    ~Broker();

    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;

    void start();
    void stop();
    uint16_t port() const { return port_; }
    size_t connectionCount() const { return server_ ? server_->connectionCount() : 0; }
    uint64_t requestCount() const { return requests_.load(); }

    // Handles one request payload; the returned Response may reference segment bytes that
    // the server sends with sendfile(). Never throws.
    Response handleRequest(std::vector<uint8_t>&& request);

    // Same, but returns the fully materialised response payload (no frame length prefix).
    // Handy for tests and debugging.
    std::vector<uint8_t> handle(const std::vector<uint8_t>& request);

    LogManager& logs() { return logs_; }

private:
    void retentionLoop();
    void replicaLoop();
    bool sleepUnlessStopping(int64_t ms);
    void notifyNewData();                        // wakes long-polling follower fetches
    void waitForNewData(uint64_t seenSeq, int64_t deadlineMs);
    void handleReplicaFetch(ByteReader& r, Response& out);

    BrokerConfig cfg_;
    LogManager logs_;
    OffsetStore offsets_;
    std::unique_ptr<Server> server_;
    uint16_t port_ = 0;
    std::atomic<uint64_t> roundRobin_{0};
    std::atomic<uint64_t> requests_{0};

    std::atomic<bool> running_{false};
    std::mutex bgMu_;
    std::condition_variable bgCv_;
    std::thread retentionThread_;
    std::thread replicaThread_;

    std::mutex knownReplicasMu_;
    std::set<uint32_t> knownReplicas_;  // follower ids that have fetched from us

    std::mutex replicaSockMu_;  // lets stop() interrupt the follower's blocking long-poll
    int replicaSockFd_ = -1;

    std::mutex dataMu_;
    std::condition_variable dataCv_;
    uint64_t dataSeq_ = 0;                  // bumped on every append / topic creation
    std::atomic<uint64_t> topicSeq_{0};     // bumped on topic creation
};

}  // namespace kestrel
