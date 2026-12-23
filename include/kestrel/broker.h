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
//   * Followers reject writes with NotLeader.
//
// Two ways to run a replicated cluster:
//   * static (--leader host:port): fixed roles, failover is manual.
//   * clustered (--peers id@host:port,...): brokers elect a leader themselves with a Raft-style
//     protocol (cluster.cpp): epochs, majority votes, heartbeats, and leader-epoch based
//     truncation of a returning ex-leader's divergent tail.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <map>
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

class Client;
struct PartitionLogEnd;

struct PeerConfig {
    uint32_t id = 0;
    std::string host;
    uint16_t port = 0;
};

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

    // Clustered mode (automatic leader election): every other broker of the cluster.
    std::vector<PeerConfig> peers;
    std::string advertisedHost = "127.0.0.1";  // how peers and clients reach this broker
    int64_t heartbeatMs = 100;
    int64_t electionTimeoutMs = 600;            // a follower waits a random time in [T, 2T)

    bool isFollower() const { return leaderPort != 0; }
    bool clustered() const { return !peers.empty(); }
};

enum class Role : uint8_t { Follower = 0, Candidate = 1, Leader = 2 };

struct ClusterStatus {
    Role role = Role::Follower;
    uint64_t epoch = 0;
    uint32_t leaderId = 0xffffffffu;
    uint64_t lastEpoch = 0;
    uint64_t elections = 0;  // elections this broker started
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
    ClusterStatus clusterStatus() const;
    bool isLeaderNow() const;

    // Fault injection (tests, kestrel-failover --nemesis partition): drop all broker-to-broker
    // traffic with these peers, in both directions, as if the network between us were cut.
    // Clients can still reach this broker. Empty set = healed.
    void setPartitionedFrom(std::set<uint32_t> peers);
    bool cutOffFrom(uint32_t peerId) const;

private:
    // ---- clustered mode (cluster.cpp) ----
    void loadClusterState();
    void persistClusterState();                       // requires clusterMu_
    void electionLoop();
    void runElection();
    void catchUpFromPeers();
    void sendHeartbeats();
    void becomeLeader(uint64_t epoch, const std::vector<uint32_t>& voters);
    void stepDown(uint64_t newEpoch);                 // requires clusterMu_
    bool syncWithLeader(Client& leader, uint64_t epoch);  // truncate divergent tails
    void handleVote(ByteReader& r, ByteWriter& w);
    void handleHeartbeat(ByteReader& r, ByteWriter& w);
    void handleLeaderInfo(ByteWriter& w);
    void handleLeaderEpochs(ByteReader& r, ByteWriter& w);
    std::vector<PartitionLogEnd> localLogEnds();
    bool followerNow() const;                         // rejects writes?
    int64_t randomElectionTimeout();

    mutable std::mutex clusterMu_;
    Role role_ = Role::Follower;
    uint64_t epoch_ = 0;
    int64_t votedFor_ = -1;
    uint64_t lastEpoch_ = 0;   // epoch of the last leader whose log we fully synced with (or led)
    uint32_t leaderId_ = 0xffffffffu;
    std::string leaderHost_;
    uint16_t leaderPort_ = 0;
    uint64_t leaderGen_ = 0;   // bumped whenever the leader we should follow changes
    int64_t lastLeaderContactMs_ = 0;
    int64_t lastQuorumMs_ = 0;
    uint64_t elections_ = 0;
    std::atomic<bool> leaderFlag_{false};
    std::thread electionThread_;
    std::mutex peerClientsMu_;
    std::map<uint32_t, std::unique_ptr<Client>> peerClients_;  // heartbeat connections
    mutable std::mutex nemesisMu_;
    std::set<uint32_t> cutOff_;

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
