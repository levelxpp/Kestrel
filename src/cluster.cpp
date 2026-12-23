// Automatic leader election for clustered mode (--peers). A compact Raft-style protocol adapted
// to Kestrel's pull-based replication:
//
//   * Epochs (Raft terms). Every broker persists (epoch, votedFor, lastEpoch) before answering,
//     so it never votes twice in one epoch, even across a crash.
//   * Followers expect a heartbeat (or a successful replica fetch) from the leader. After a
//     randomised timeout in [T, 2T) a follower becomes a candidate, bumps the epoch and asks its
//     peers for votes. A majority makes it leader. A leader that cannot reach a majority for T
//     steps down (check-quorum), so a partitioned ex-leader stops accepting writes.
//   * Up-to-date rule (keeps committed data). A vote is granted only to a candidate whose
//     lastEpoch is newer, or equal and whose log end is >= the voter's in every partition.
//     Committed (acks=all) records are on every in-sync replica, and a winner needs a majority,
//     so every committed record is on at least one voter, and therefore on the winner.
//   * Followers' positions can differ per partition (A ahead on p0, B ahead on p1), which would
//     make the per-partition rule refuse both. A would-be candidate therefore first copies what
//     its same-epoch peers have and it lacks ("peer catch-up"), then campaigns.
//   * Fencing and truncation. Replica fetches carry the epoch; a stale leader that sees a newer
//     epoch steps down. Each partition keeps a leader-epoch cache (epoch -> first offset). A
//     broker that starts following a new leader asks for the leader's cache and truncates any
//     divergent tail (records it wrote as leader that were never replicated) before fetching.
//   * A new leader seeds the replicas that voted for it as in-sync at its current HW, so the
//     HW does not jump ahead of them and acks=all does not wait for brokers that are down.

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <future>
#include <iostream>
#include <random>

#include "kestrel/broker.h"
#include "kestrel/client.h"
#include "kestrel/protocol.h"

namespace kestrel {
namespace fs = std::filesystem;

namespace {
size_t majorityOf(size_t clusterSize) { return clusterSize / 2 + 1; }
}  // namespace

// ------------------------------------------------------------------ state

void Broker::loadClusterState() {
    std::lock_guard lock(clusterMu_);
    FILE* f = std::fopen((cfg_.dataDir / "__cluster.state").c_str(), "r");
    if (f) {
        unsigned long long e = 0, last = 0;
        long long voted = -1;
        if (std::fscanf(f, "%llu %lld %llu", &e, &voted, &last) == 3) {
            epoch_ = e;
            votedFor_ = voted;
            lastEpoch_ = last;
        }
        std::fclose(f);
    }
    lastLeaderContactMs_ = nowMillis();
}

void Broker::persistClusterState() {
    const fs::path tmp = cfg_.dataDir / "__cluster.state.tmp";
    const std::string line = std::to_string(epoch_) + " " + std::to_string(votedFor_) + " " +
                             std::to_string(lastEpoch_) + "\n";
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) throw std::runtime_error("cannot write cluster state");
    const bool ok = ::write(fd, line.data(), line.size()) == static_cast<ssize_t>(line.size()) && ::fsync(fd) == 0;
    ::close(fd);
    if (!ok) throw std::runtime_error("cannot persist cluster state");
    fs::rename(tmp, cfg_.dataDir / "__cluster.state");
}

ClusterStatus Broker::clusterStatus() const {
    std::lock_guard lock(clusterMu_);
    ClusterStatus s;
    s.role = role_;
    s.epoch = epoch_;
    s.leaderId = leaderId_;
    s.lastEpoch = lastEpoch_;
    s.elections = elections_;
    return s;
}

void Broker::setPartitionedFrom(std::set<uint32_t> peers) {
    std::lock_guard lock(nemesisMu_);
    cutOff_ = std::move(peers);
}

bool Broker::cutOffFrom(uint32_t peerId) const {
    std::lock_guard lock(nemesisMu_);
    return cutOff_.count(peerId) != 0;
}

bool Broker::isLeaderNow() const { return cfg_.clustered() ? leaderFlag_.load() : !cfg_.isFollower(); }
bool Broker::followerNow() const { return !isLeaderNow(); }

int64_t Broker::randomElectionTimeout() {
    static thread_local std::mt19937_64 rng(std::random_device{}() ^ (uint64_t(cfg_.brokerId) << 32));
    std::uniform_int_distribution<int64_t> d(cfg_.electionTimeoutMs, 2 * cfg_.electionTimeoutMs - 1);
    return d(rng);
}

std::vector<PartitionLogEnd> Broker::localLogEnds() {
    std::vector<PartitionLogEnd> out;
    for (const auto& [topic, n] : logs_.topics()) {
        for (uint32_t p = 0; p < n; ++p) out.push_back({topic, p, logs_.partition(topic, p).logEndOffset()});
    }
    return out;
}

// ------------------------------------------------------------------ role changes

void Broker::stepDown(uint64_t newEpoch) {
    if (newEpoch > epoch_) {
        epoch_ = newEpoch;
        votedFor_ = -1;
    }
    if (role_ == Role::Leader) std::cerr << "broker " << cfg_.brokerId << ": stepping down in epoch " << epoch_ << "\n";
    role_ = Role::Follower;
    if (leaderFlag_.exchange(false)) logs_.setFollowerMode(true);
    leaderId_ = kNoLeader;
    ++leaderGen_;
    persistClusterState();
}

void Broker::becomeLeader(uint64_t epoch, const std::vector<uint32_t>& voters) {
    std::lock_guard lock(clusterMu_);
    if (role_ != Role::Candidate || epoch_ != epoch) return;
    const int64_t now = nowMillis();
    for (Partition* p : logs_.allPartitions()) {
        // Seed first (while still in follower mode), so the HW cannot jump to our log end.
        p->seedReplicas(voters, p->highWatermarkUnlocked(), now);
        p->setFollowerMode(false);
        p->assignEpoch(epoch);
    }
    logs_.setFollowerMode(false);
    {
        std::lock_guard k(knownReplicasMu_);
        knownReplicas_ = std::set<uint32_t>(voters.begin(), voters.end());
    }
    role_ = Role::Leader;
    leaderId_ = cfg_.brokerId;
    leaderHost_ = cfg_.advertisedHost;
    leaderPort_ = port_;
    lastEpoch_ = epoch;
    lastQuorumMs_ = now;
    ++leaderGen_;
    persistClusterState();
    leaderFlag_ = true;
    std::cerr << "broker " << cfg_.brokerId << ": elected leader for epoch " << epoch << " (" << voters.size() + 1
              << "/" << cfg_.peers.size() + 1 << " votes)\n";
}

// ------------------------------------------------------------------ background loop

void Broker::electionLoop() {
    int64_t timeout = randomElectionTimeout();
    int64_t lastHeartbeat = 0;
    while (sleepUnlessStopping(10)) {
        const int64_t now = nowMillis();
        if (leaderFlag_) {
            if (now - lastHeartbeat >= cfg_.heartbeatMs) {
                sendHeartbeats();
                lastHeartbeat = nowMillis();
            }
            std::lock_guard lock(clusterMu_);
            if (role_ == Role::Leader && nowMillis() - lastQuorumMs_ > cfg_.electionTimeoutMs) {
                std::cerr << "broker " << cfg_.brokerId << ": lost contact with a majority\n";
                stepDown(epoch_);
            }
            continue;
        }
        lastHeartbeat = 0;
        int64_t silentFor;
        {
            std::lock_guard lock(clusterMu_);
            silentFor = now - lastLeaderContactMs_;
        }
        if (silentFor >= timeout) {
            runElection();
            timeout = randomElectionTimeout();
            std::lock_guard lock(clusterMu_);
            lastLeaderContactMs_ = nowMillis();
        }
    }
}

void Broker::sendHeartbeats() {
    uint64_t epoch;
    {
        std::lock_guard lock(clusterMu_);
        epoch = epoch_;
    }
    std::vector<std::future<int64_t>> futs;  // peer epoch, or -1 if unreachable
    for (const auto& peer : cfg_.peers) {
        futs.push_back(std::async(std::launch::async, [this, peer, epoch]() -> int64_t {
            if (cutOffFrom(peer.id)) return -1;
            std::unique_ptr<Client> c;
            {
                std::lock_guard lock(peerClientsMu_);
                c = std::move(peerClients_[peer.id]);
            }
            try {
                if (!c) c = std::make_unique<Client>(peer.host, peer.port, static_cast<int>(cfg_.heartbeatMs * 3 + 100));
                const uint64_t theirs = c->heartbeat(cfg_.brokerId, epoch, cfg_.advertisedHost, port_);
                std::lock_guard lock(peerClientsMu_);
                peerClients_[peer.id] = std::move(c);
                return static_cast<int64_t>(theirs);
            } catch (const std::exception&) {
                return -1;
            }
        }));
    }
    size_t acks = 1;
    uint64_t highest = epoch;
    for (auto& f : futs) {
        const int64_t e = f.get();
        if (e < 0) continue;
        if (static_cast<uint64_t>(e) <= epoch) ++acks;
        highest = std::max(highest, static_cast<uint64_t>(e));
    }
    std::lock_guard lock(clusterMu_);
    if (role_ != Role::Leader || epoch_ != epoch) return;
    if (highest > epoch_) {
        stepDown(highest);
        return;
    }
    if (acks >= majorityOf(cfg_.peers.size() + 1)) lastQuorumMs_ = nowMillis();
}

void Broker::catchUpFromPeers() {
    uint64_t myLast;
    {
        std::lock_guard lock(clusterMu_);
        myLast = lastEpoch_;
    }
    const int64_t deadline = nowMillis() + cfg_.electionTimeoutMs;
    for (const auto& peer : cfg_.peers) {
        if (!running_ || nowMillis() > deadline) break;
        if (cutOffFrom(peer.id)) continue;
        try {
            Client c(peer.host, peer.port, static_cast<int>(cfg_.electionTimeoutMs));
            const LeaderInfoResult info = c.leaderInfo();
            if (info.lastEpoch != myLast || info.role == 2) continue;  // different history, or a leader exists
            // Topics we have not seen yet.
            for (const auto& [topic, n] : c.metadata()) {
                try {
                    logs_.partitionCount(topic);
                } catch (const KafkaError&) {
                    logs_.createTopic(topic, n);
                    std::vector<std::pair<std::string, uint32_t>> parts;
                    for (uint32_t p = 0; p < n; ++p) parts.emplace_back(topic, p);
                    const auto eps = c.leaderEpochs(parts);
                    for (uint32_t p = 0; p < n && p < eps.size(); ++p) logs_.partition(topic, p).replaceEpochs(eps[p].epochs);
                }
            }
            for (int round = 0; round < 64 && nowMillis() < deadline; ++round) {
                std::vector<ReplicaFetchPartition> wanted;
                for (const auto& e : localLogEnds()) wanted.push_back({e.topic, e.partition, e.logEnd, 0});
                const auto res = c.replicaFetch(cfg_.brokerId, 0, 1u << 20, wanted, 0, kReplicaFetchPeerCatchUp);
                size_t copied = 0;
                for (const auto& r : res) {
                    if (r.error != ErrorCode::None || r.bytes.empty()) continue;
                    Partition& part = logs_.partition(r.topic, r.partition);
                    copied += part.appendRaw(r.bytes.data(), r.bytes.size());
                    part.applyProducerEntries(r.producers);
                }
                if (copied == 0) break;
            }
        } catch (const std::exception&) {
            // unreachable peer: nothing to copy from it
        }
    }
}

void Broker::runElection() {
    catchUpFromPeers();
    uint64_t epoch, lastEpoch;
    {
        std::lock_guard lock(clusterMu_);
        if (role_ == Role::Leader || !running_) return;
        ++epoch_;
        votedFor_ = cfg_.brokerId;
        role_ = Role::Candidate;
        leaderId_ = kNoLeader;
        ++leaderGen_;
        ++elections_;
        persistClusterState();
        epoch = epoch_;
        lastEpoch = lastEpoch_;
    }
    const auto ends = localLogEnds();
    std::vector<std::future<VoteResult>> futs;
    for (const auto& peer : cfg_.peers) {
        futs.push_back(std::async(std::launch::async, [this, peer, epoch, lastEpoch, &ends]() {
            if (cutOffFrom(peer.id)) return VoteResult{};
            try {
                Client c(peer.host, peer.port, static_cast<int>(cfg_.electionTimeoutMs / 2 + 50));
                return c.vote(cfg_.brokerId, epoch, lastEpoch, ends);
            } catch (const std::exception&) {
                return VoteResult{};
            }
        }));
    }
    std::vector<uint32_t> voters;
    uint64_t highest = epoch;
    for (size_t i = 0; i < futs.size(); ++i) {
        const VoteResult v = futs[i].get();
        highest = std::max(highest, v.epoch);
        if (v.granted && v.epoch == epoch) voters.push_back(cfg_.peers[i].id);
    }
    {
        std::lock_guard lock(clusterMu_);
        if (role_ != Role::Candidate || epoch_ != epoch) return;
        if (highest > epoch_) {
            stepDown(highest);
            return;
        }
        if (voters.size() + 1 < majorityOf(cfg_.peers.size() + 1)) {
            role_ = Role::Follower;  // lost: wait for a leader or the next timeout
            return;
        }
    }
    becomeLeader(epoch, voters);
}

// ------------------------------------------------------------------ follower sync

bool Broker::syncWithLeader(Client& leader, uint64_t epoch) {
    std::vector<std::pair<std::string, uint32_t>> parts;
    for (const auto& [topic, n] : logs_.topics()) {
        for (uint32_t p = 0; p < n; ++p) parts.emplace_back(topic, p);
    }
    const auto res = leader.leaderEpochs(parts);
    for (size_t i = 0; i < parts.size() && i < res.size(); ++i) {
        if (res[i].error != ErrorCode::None) continue;
        Partition& p = logs_.partition(parts[i].first, parts[i].second);
        const auto& le = res[i].epochs;
        const uint64_t mine = p.lastEpoch();
        const uint64_t leo = p.logEndOffset();
        // Where does the leader's log stop agreeing with ours? (Kafka's OffsetsForLeaderEpoch.)
        uint64_t end = res[i].logEnd;
        if (mine != 0) {
            size_t k = le.size();
            for (size_t j = 0; j < le.size(); ++j) {
                if (le[j].first <= mine) k = j;
            }
            if (k == le.size()) end = le.empty() ? res[i].logEnd : le.front().second;
            else if (k + 1 < le.size()) end = le[k + 1].second;
        }
        if (leo > end) {
            const uint64_t dropped = p.truncateTo(end);
            std::cerr << "broker " << cfg_.brokerId << ": truncated " << dropped << " divergent record(s) of "
                      << parts[i].first << "-" << parts[i].second << " to offset " << end << "\n";
        }
        p.replaceEpochs(le);
    }
    std::lock_guard lock(clusterMu_);
    if (epoch_ != epoch) return false;
    lastEpoch_ = epoch;
    persistClusterState();
    return true;
}

// ------------------------------------------------------------------ request handlers

void Broker::handleVote(ByteReader& r, ByteWriter& w) {
    const uint32_t candidate = r.u32();
    const uint64_t epoch = r.u64();
    const uint64_t candLastEpoch = r.u64();
    const uint32_t n = r.u32();
    std::map<std::pair<std::string, uint32_t>, uint64_t> ends;
    for (uint32_t i = 0; i < n; ++i) {
        std::string t = r.str();
        const uint32_t p = r.u32();
        ends[{std::move(t), p}] = r.u64();
    }

    if (cutOffFrom(candidate)) throw std::runtime_error("network partition (injected)");
    std::lock_guard lock(clusterMu_);
    const int64_t now = nowMillis();
    // Leader stickiness: while we hear from a live leader (or are one with a quorum), ignore
    // candidates. Stops a broker that was briefly cut off from disrupting a healthy cluster.
    const bool sticky = (role_ == Role::Follower && leaderId_ != kNoLeader &&
                         now - lastLeaderContactMs_ < cfg_.electionTimeoutMs) ||
                        (role_ == Role::Leader && now - lastQuorumMs_ < cfg_.electionTimeoutMs);
    bool granted = false;
    if (!sticky) {
        if (epoch > epoch_) stepDown(epoch);
        bool upToDate = candLastEpoch > lastEpoch_;
        if (candLastEpoch == lastEpoch_) {
            upToDate = true;
            for (const auto& e : localLogEnds()) {
                auto it = ends.find({e.topic, e.partition});
                // A candidate that lacks one of our partitions (even an empty one) would lose a topic.
                if (it == ends.end() || e.logEnd > it->second) {
                    upToDate = false;
                    break;
                }
            }
        }
        if (epoch == epoch_ && (votedFor_ < 0 || votedFor_ == candidate) && upToDate) {
            votedFor_ = candidate;
            persistClusterState();
            granted = true;
            lastLeaderContactMs_ = now;  // give the candidate time to win before we try ourselves
        }
    }
    w.u64(epoch_);
    w.u8(granted ? 1 : 0);
}

void Broker::handleHeartbeat(ByteReader& r, ByteWriter& w) {
    const uint32_t leaderId = r.u32();
    const uint64_t epoch = r.u64();
    std::string host = r.str();
    const uint16_t port = r.u16();
    if (cutOffFrom(leaderId)) throw std::runtime_error("network partition (injected)");
    std::lock_guard lock(clusterMu_);
    if (epoch >= epoch_ && leaderId != cfg_.brokerId) {
        if (epoch > epoch_ || role_ != Role::Follower) stepDown(epoch);
        if (leaderId_ != leaderId || leaderHost_ != host || leaderPort_ != port) {
            leaderId_ = leaderId;
            leaderHost_ = std::move(host);
            leaderPort_ = port;
            ++leaderGen_;
        }
        lastLeaderContactMs_ = nowMillis();
    }
    w.u64(epoch_);
}

void Broker::handleLeaderInfo(ByteWriter& w) {
    if (!cfg_.clustered()) {
        const bool leader = !cfg_.isFollower();
        w.u64(0);
        w.u32(leader ? cfg_.brokerId : kNoLeader);
        w.str(leader ? cfg_.advertisedHost : cfg_.leaderHost);
        w.u16(leader ? port_ : cfg_.leaderPort);
        w.u64(0);
        w.u8(leader ? 2 : 0);
        return;
    }
    std::lock_guard lock(clusterMu_);
    w.u64(epoch_);
    w.u32(leaderId_);
    w.str(leaderHost_);
    w.u16(leaderPort_);
    w.u64(lastEpoch_);
    w.u8(static_cast<uint8_t>(role_));
}

void Broker::handleLeaderEpochs(ByteReader& r, ByteWriter& w) {
    const uint32_t n = r.u32();
    if (n > 100000) throw KafkaError(ErrorCode::InvalidRequest, "too many partitions");
    std::vector<std::pair<std::string, uint32_t>> parts;
    for (uint32_t i = 0; i < n; ++i) {
        std::string t = r.str();
        parts.emplace_back(std::move(t), r.u32());
    }
    w.u32(n);
    for (const auto& [t, p] : parts) {
        try {
            Partition& part = logs_.partition(t, p);
            const auto eps = part.epochs();
            w.u16(0);
            w.u64(part.logEndOffset());
            w.u32(static_cast<uint32_t>(eps.size()));
            for (const auto& [e, s] : eps) {
                w.u64(e);
                w.u64(s);
            }
        } catch (const KafkaError& e) {
            w.u16(static_cast<uint16_t>(e.code()));
            w.u64(0);
            w.u32(0);
        }
    }
}

}  // namespace kestrel
