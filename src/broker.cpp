#include "kestrel/broker.h"

#include <sys/socket.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <thread>

#include "kestrel/bytes.h"
#include "kestrel/client.h"
#include "kestrel/net.h"
#include "kestrel/protocol.h"

namespace kestrel {
namespace {

PartitionConfig partitionConfigFor(const BrokerConfig& cfg) {
    PartitionConfig p = cfg.partition;
    p.followerMode = cfg.isFollower() || cfg.clustered();  // clustered brokers start as followers
    return p;
}

// Collects response bytes and zero-copy file ranges in order.
class BodyBuilder {
public:
    ByteWriter& w() { return cur_; }
    void file(std::shared_ptr<Segment> seg, uint64_t pos, uint64_t len) {
        flush();
        out_.addFile(std::move(seg), pos, len);
    }
    Response finish() {
        flush();
        return std::move(out_);
    }

private:
    void flush() {
        out_.addBytes(cur_.buffer());
        cur_ = ByteWriter();
    }
    ByteWriter cur_;
    Response out_;
};

}  // namespace

Broker::Broker(BrokerConfig config)
    : cfg_(std::move(config)),
      logs_(cfg_.dataDir, partitionConfigFor(cfg_)),
      offsets_(cfg_.dataDir / "__consumer_offsets.tsv") {}

Broker::~Broker() { stop(); }

void Broker::start() {
    Fd listenFd = net::listenTcp(cfg_.host, cfg_.port);
    port_ = net::localPort(listenFd.get());
    server_ = std::make_unique<Server>(std::move(listenFd), cfg_.workerThreads,
                                       [this](std::vector<uint8_t>&& req) { return handleRequest(std::move(req)); });
    running_ = true;
    if (cfg_.clustered()) loadClusterState();
    server_->start();
    if (cfg_.retentionBytes >= 0 || cfg_.retentionMs >= 0) {
        retentionThread_ = std::thread([this] { retentionLoop(); });
    }
    if (cfg_.isFollower() || cfg_.clustered()) replicaThread_ = std::thread([this] { replicaLoop(); });
    if (cfg_.clustered()) electionThread_ = std::thread([this] { electionLoop(); });
}

void Broker::stop() {
    if (!running_.exchange(false)) return;
    { std::lock_guard lock(bgMu_); }
    bgCv_.notify_all();
    notifyNewData();  // release long-polling fetches
    {
        std::lock_guard lock(replicaSockMu_);
        if (replicaSockFd_ >= 0) ::shutdown(replicaSockFd_, SHUT_RDWR);  // unblock our own long-poll
    }
    if (electionThread_.joinable()) electionThread_.join();
    if (retentionThread_.joinable()) retentionThread_.join();
    if (replicaThread_.joinable()) replicaThread_.join();
    if (server_) server_->stop();
    logs_.flushAll();
}

bool Broker::sleepUnlessStopping(int64_t ms) {
    std::unique_lock lock(bgMu_);
    bgCv_.wait_for(lock, std::chrono::milliseconds(ms), [this] { return !running_.load(); });
    return running_;
}

void Broker::notifyNewData() {
    {
        std::lock_guard lock(dataMu_);
        ++dataSeq_;
    }
    dataCv_.notify_all();
}

void Broker::waitForNewData(uint64_t seenSeq, int64_t deadlineMs) {
    std::unique_lock lock(dataMu_);
    const int64_t left = deadlineMs - nowMillis();
    if (left <= 0) return;
    dataCv_.wait_for(lock, std::chrono::milliseconds(left),
                     [&] { return dataSeq_ != seenSeq || !running_.load(); });
}

// ------------------------------------------------------------------ background jobs

void Broker::retentionLoop() {
    while (sleepUnlessStopping(cfg_.retentionCheckMs)) {
        const int64_t now = nowMillis();
        for (Partition* p : logs_.allPartitions()) {
            try {
                p->enforceRetention(cfg_.retentionBytes, cfg_.retentionMs, now);
            } catch (const std::exception& e) {
                std::cerr << "retention error: " << e.what() << "\n";
            }
        }
    }
}

void Broker::replicaLoop() {
    std::unique_ptr<Client> leader;
    auto dropLeader = [&] {
        std::lock_guard lock(replicaSockMu_);
        replicaSockFd_ = -1;
        leader.reset();
    };
    bool reportedDown = false;
    std::vector<ReplicaFetchPartition> wanted;
    int64_t lastMetadataMs = 0;
    // Clustered mode: the leader to follow changes over time (see cluster.cpp).
    std::string curHost = cfg_.leaderHost;
    uint16_t curPort = cfg_.leaderPort;
    uint64_t curEpoch = 0, curGen = ~0ull;
    bool synced = !cfg_.clustered();

    while (running_) {
        if (cfg_.clustered()) {
            bool follow;
            uint64_t gen;
            {
                std::lock_guard lock(clusterMu_);
                follow = role_ == Role::Follower && leaderId_ != kNoLeader && leaderId_ != cfg_.brokerId;
                gen = leaderGen_;
                if (gen != curGen) {
                    curHost = leaderHost_;
                    curPort = leaderPort_;
                    curEpoch = epoch_;
                }
            }
            if (!follow || gen != curGen) {
                dropLeader();
                synced = false;
                wanted.clear();
                curGen = follow ? gen : ~0ull;
                if (!follow) {
                    sleepUnlessStopping(10);
                    continue;
                }
            }
        }
        try {
            if (!leader) {
                // Socket timeout must exceed the long-poll time, or idle polls would look like failures.
                auto c = std::make_unique<Client>(curHost, curPort, static_cast<int>(cfg_.replicaMaxWaitMs) + 3000);
                std::lock_guard lock(replicaSockMu_);
                if (!running_) break;
                replicaSockFd_ = c->socketFd();
                leader = std::move(c);
                std::cerr << "replica " << cfg_.brokerId << ": connected to leader " << curHost << ":" << curPort
                          << "\n";
                reportedDown = false;
                lastMetadataMs = 0;
            }
            if (cfg_.clustered()) {
                uint32_t lid;
                {
                    std::lock_guard lock(clusterMu_);
                    lid = leaderId_;
                }
                if (cutOffFrom(lid)) throw std::runtime_error("network partition (injected)");
            }
            if (!synced) {
                // New leader: cut any divergent tail before fetching (leader-epoch truncation).
                if (!syncWithLeader(*leader, curEpoch)) continue;
                synced = true;
            }

            // Refresh the topic list now and then (and right after an empty poll, which is
            // usually caused by a new topic being created on the leader).
            const int64_t now = nowMillis();
            if (wanted.empty() || now - lastMetadataMs > 1000) {
                // Keep the HWs we already know, otherwise the leader would answer the next
                // long-poll immediately (HW > 0) and we would spin.
                std::map<std::pair<std::string, uint32_t>, uint64_t> knownHw;
                for (const auto& w : wanted) knownHw[{w.topic, w.partition}] = w.knownHighWatermark;
                wanted.clear();
                for (const auto& [topic, count] : leader->metadata()) {
                    uint32_t local = 0;
                    try {
                        local = logs_.partitionCount(topic);
                    } catch (const KafkaError&) {
                        logs_.createTopic(topic, count);  // mirror the leader's topic layout
                        local = count;
                        if (cfg_.clustered()) {
                            std::vector<std::pair<std::string, uint32_t>> parts;
                            for (uint32_t p = 0; p < count; ++p) parts.emplace_back(topic, p);
                            const auto eps = leader->leaderEpochs(parts);
                            for (uint32_t p = 0; p < count && p < eps.size(); ++p) {
                                logs_.partition(topic, p).replaceEpochs(eps[p].epochs);
                            }
                        }
                    }
                    for (uint32_t p = 0; p < std::min(count, local); ++p) {
                        auto it = knownHw.find({topic, p});
                        wanted.push_back({topic, p, 0, it == knownHw.end() ? 0 : it->second});
                    }
                }
                lastMetadataMs = now;
                // Even with nothing to replicate we still send the (empty) long-poll: it registers
                // this follower with the leader and returns as soon as a topic is created.
            }

            for (auto& w : wanted) w.offset = logs_.partition(w.topic, w.partition).logEndOffset();
            const auto results =
                leader->replicaFetch(cfg_.brokerId, cfg_.replicaMaxWaitMs, 1u << 20, wanted, curEpoch);
            if (cfg_.clustered()) {
                std::lock_guard lock(clusterMu_);
                if (leaderGen_ == curGen) lastLeaderContactMs_ = nowMillis();  // a fetch counts as a heartbeat
                else continue;  // leader changed while we were polling: discard this response
            }

            bool progressed = false;  // new records or a new HW: the poll was not spurious
            for (size_t i = 0; i < results.size(); ++i) {
                const auto& res = results[i];
                if (i < wanted.size() && wanted[i].knownHighWatermark != res.highWatermark) {
                    wanted[i].knownHighWatermark = res.highWatermark;
                    progressed = true;
                }
                Partition& part = logs_.partition(res.topic, res.partition);
                if (res.error == ErrorCode::OffsetOutOfRange) {
                    // Our log no longer lines up with the leader's (it deleted old data, or we are
                    // ahead after a leader change). Restart from the leader's log start.
                    const OffsetsInfo o = leader->listOffsets(res.topic, res.partition);
                    std::cerr << "replica: resetting " << res.topic << "-" << res.partition << " to offset "
                              << o.logStart << "\n";
                    part.resetTo(o.logStart);
                    continue;
                }
                if (res.error != ErrorCode::None) continue;  // e.g. topic still being created
                if (!res.bytes.empty()) {
                    part.appendRaw(res.bytes.data(), res.bytes.size());
                    part.applyProducerEntries(res.producers);
                    progressed = true;
                }
                part.setLeaderHighWatermark(res.highWatermark);
            }
            // Woken without progress (usually a new topic) or the lists disagree: refresh metadata.
            if (!progressed || results.size() != wanted.size()) lastMetadataMs = 0;
        } catch (const std::exception& e) {
            if (!running_) break;
            if (!reportedDown) {
                std::cerr << "replica " << cfg_.brokerId << ": leader unavailable (" << e.what()
                          << "), retrying...\n";
                reportedDown = true;
            }
            dropLeader();
            if (cfg_.clustered()) {
                synced = false;
                sleepUnlessStopping(20);
            } else {
                sleepUnlessStopping(500);
            }
        }
    }
    dropLeader();
}

// ------------------------------------------------------------------ request handling

std::vector<uint8_t> Broker::handle(const std::vector<uint8_t>& request) {
    Response r = handleRequest(std::vector<uint8_t>(request));
    std::vector<uint8_t> out;
    for (const auto& ch : r.chunks) {
        if (ch.file) {
            Segment::Range range;
            range.position = ch.filePos;
            range.length = ch.fileLen;
            ch.file->readRange(range, out);
        } else {
            out.insert(out.end(), ch.bytes.begin(), ch.bytes.end());
        }
    }
    out.erase(out.begin(), out.begin() + 4);  // drop the frame length prefix
    return out;
}

void Broker::handleReplicaFetch(ByteReader& r, Response& out) {
    const uint32_t replicaId = r.u32();
    if (cfg_.clustered() && cutOffFrom(replicaId)) throw std::runtime_error("network partition (injected)");
    const uint64_t reqEpoch = r.u64();
    const bool peerCatchUp = (r.u8() & kReplicaFetchPeerCatchUp) != 0;
    if (!peerCatchUp) {
        if (cfg_.clustered()) {
            std::lock_guard lock(clusterMu_);
            if (reqEpoch > epoch_) {
                stepDown(reqEpoch);  // someone saw a newer leader: we are stale
                throw KafkaError(ErrorCode::FencedLeaderEpoch, "newer epoch " + std::to_string(reqEpoch));
            }
            if (reqEpoch < epoch_) throw KafkaError(ErrorCode::FencedLeaderEpoch, "current epoch " + std::to_string(epoch_));
        }
        if (followerNow()) throw KafkaError(ErrorCode::NotLeader, "this broker is a read-only follower");
        std::lock_guard lock(knownReplicasMu_);
        knownReplicas_.insert(replicaId);
    }
    const uint32_t maxWait = r.u32();
    const int64_t deadline = nowMillis() + (peerCatchUp ? 0 : std::min<uint32_t>(maxWait, 5000));
    const uint32_t maxBytesPer = std::min(r.u32(), kMaxFetchBytes);
    const uint32_t n = r.u32();
    if (n > 100000) throw KafkaError(ErrorCode::InvalidRequest, "too many partitions");
    struct Want {
        std::string topic;
        uint32_t partition;
        uint64_t offset;
        uint64_t knownHw;
    };
    std::vector<Want> wants;
    for (uint32_t i = 0; i < n; ++i) {
        Want w;
        w.topic = r.str();
        w.partition = r.u32();
        w.offset = r.u64();
        w.knownHw = r.u64();
        wants.push_back(std::move(w));
    }

    // The follower asks for `offset`, which proves it has everything below it.
    for (const auto& w : wants) {
        if (peerCatchUp) break;
        try {
            logs_.partition(w.topic, w.partition).recordReplicaFetch(replicaId, w.offset, nowMillis());
        } catch (const KafkaError&) {
        }
    }

    const uint64_t topicsAtStart = topicSeq_.load();
    while (true) {
        uint64_t seq;
        {
            std::lock_guard lock(dataMu_);
            seq = dataSeq_;
        }
        BodyBuilder body;
        body.w().u32(n);
        uint64_t total = 0;
        bool anyData = false;
        for (const auto& w : wants) {
            body.w().str(w.topic);
            body.w().u32(w.partition);
            try {
                Partition& part = logs_.partition(w.topic, w.partition);
                const size_t budget = total >= kMaxReplicaFetchBytes ? 0 : maxBytesPer;
                FetchSlice s = budget > 0 ? part.slice(w.offset, budget, /*upToLogEnd=*/true)
                                          : part.slice(w.offset, 1, true, /*mustReturnOne=*/false);
                body.w().u16(0);
                body.w().u64(s.highWatermark);
                body.w().u64(s.logStartOffset);
                body.w().u32(static_cast<uint32_t>(s.range.length));
                body.file(s.segment, s.range.position, s.range.length);
                // Producer state for the records in this chunk, so followers can deduplicate too.
                const auto prods = s.range.empty() ? std::vector<Partition::ProducerEntry>{}
                                                   : part.producerEntriesIn(s.range.firstOffset, s.range.endOffset);
                body.w().u32(static_cast<uint32_t>(prods.size()));
                for (const auto& pe : prods) {
                    body.w().u64(pe.producerId);
                    body.w().u32(pe.sequence);
                    body.w().u64(pe.baseOffset);
                    body.w().u64(pe.lastOffset);
                }
                total += s.range.length;
                // New records, or a HW the follower hasn't seen yet (its consumers are waiting
                // for it), both end the long-poll.
                anyData = anyData || !s.range.empty() || s.highWatermark > w.knownHw;
            } catch (const KafkaError& e) {
                body.w().u16(static_cast<uint16_t>(e.code()));
                body.w().u64(0);
                body.w().u64(0);
                body.w().u32(0);
                body.w().u32(0);  // no producer entries
                anyData = true;  // report errors right away
            }
        }
        // Return early if a topic was created: the follower must add it to its fetch list.
        const bool newTopics = topicSeq_.load() != topicsAtStart;
        if (anyData || newTopics || nowMillis() >= deadline || !running_ || (!peerCatchUp && followerNow())) {
            if (!anyData && !peerCatchUp) {
                // The follower waited the whole poll with nothing to fetch, i.e. it is fully caught
                // up right now. Record that at response time too, otherwise an idle but healthy
                // follower would look lagging for up to maxWaitMs and could drop out of the ISR.
                for (const auto& w : wants) {
                    try {
                        logs_.partition(w.topic, w.partition).recordReplicaFetch(replicaId, w.offset, nowMillis());
                    } catch (const KafkaError&) {
                    }
                }
            }
            out = body.finish();
            return;
        }
        waitForNewData(seq, deadline);  // long poll: hold the request until something is appended
    }
}

Response Broker::handleRequest(std::vector<uint8_t>&& request) {
    ++requests_;
    uint32_t correlationId = 0;
    ErrorCode code = ErrorCode::None;
    std::string message;
    Response body;
    BodyBuilder simple;  // for requests whose body is plain bytes or a single file range

    auto requireLeader = [this] {
        if (followerNow()) throw KafkaError(ErrorCode::NotLeader, "this broker is not the leader");
    };

    try {
        ByteReader r(request);
        const auto api = static_cast<ApiKey>(r.u16());
        correlationId = r.u32();
        ByteWriter& w = simple.w();

        switch (api) {
            case ApiKey::CreateTopic: {
                requireLeader();
                const std::string topic = r.str();
                const uint32_t partitions = r.u32();
                try {
                    logs_.createTopic(topic, partitions);
                } catch (const KafkaError& e) {
                    // Clustered: a retry of a create that timed out below waits for replication again.
                    if (!cfg_.clustered() || e.code() != ErrorCode::TopicExists ||
                        logs_.partitionCount(topic) != partitions) {
                        throw;
                    }
                }
                if (cfg_.clustered()) {
                    uint64_t e;
                    {
                        std::lock_guard lock(clusterMu_);
                        e = epoch_;
                    }
                    for (uint32_t p = 0; p < partitions; ++p) logs_.partition(topic, p).assignEpoch(e);
                }
                // Like Kafka, a new partition starts with every known follower in its ISR
                // (an empty log is trivially in sync). Otherwise acks=all on a brand-new topic
                // would be acknowledged by the leader alone until the follower noticed the topic.
                {
                    std::lock_guard lock(knownReplicasMu_);
                    const int64_t now = nowMillis();
                    for (uint32_t p = 0; p < partitions; ++p) {
                        for (uint32_t id : knownReplicas_) logs_.partition(topic, p).recordReplicaFetch(id, 0, now, true);
                    }
                }
                ++topicSeq_;
                notifyNewData();  // ends followers' long-polls so they pick up the new topic now
                if (cfg_.clustered() && cfg_.minInsyncReplicas > 1) {
                    // Like acks=all for metadata: answer only once enough followers have the topic,
                    // so a leader change cannot lose a topic the client was told exists.
                    const int64_t deadline = nowMillis() + cfg_.ackTimeoutMs;
                    for (uint32_t p = 0; p < partitions; ++p) {
                        Partition& part = logs_.partition(topic, p);
                        while (part.replicasThatFetched() + 1 < cfg_.minInsyncReplicas) {
                            if (nowMillis() > deadline || !isLeaderNow() || !running_) {
                                throw KafkaError(ErrorCode::RequestTimedOut, "topic not yet on enough replicas");
                            }
                            std::this_thread::sleep_for(std::chrono::milliseconds(5));
                        }
                    }
                }
                break;
            }
            case ApiKey::Produce: {
                requireLeader();
                const std::string topic = r.str();
                const int32_t requested = r.i32();
                const int16_t acks = static_cast<int16_t>(r.u16());
                const uint32_t count = r.u32();
                if (count == 0 || count > kMaxBatchRecords) {
                    throw KafkaError(ErrorCode::InvalidRequest, "batch size must be in [1, 100000]");
                }
                std::vector<Record> records;
                records.reserve(std::min<uint32_t>(count, 10000));
                for (uint32_t i = 0; i < count; ++i) {
                    Record rec;
                    rec.key = r.bytes();
                    rec.value = r.bytes();
                    if (rec.key.size() + rec.value.size() > kMaxRecordBytes) {
                        throw KafkaError(ErrorCode::RecordTooLarge, "key + value exceeds 1 MiB");
                    }
                    records.push_back(std::move(rec));
                }
                // Optional idempotent-producer fields (older clients simply omit them).
                const bool idempotent = r.remaining() >= 12;
                uint64_t producerId = 0;
                uint32_t sequence = 0;
                if (idempotent) {
                    producerId = r.u64();
                    sequence = r.u32();
                    if (requested < 0) {
                        throw KafkaError(ErrorCode::InvalidRequest, "idempotent produce needs an explicit partition");
                    }
                }

                const uint32_t n = logs_.partitionCount(topic);
                uint32_t p;
                if (requested >= 0) {
                    p = static_cast<uint32_t>(requested);
                } else if (!records.front().key.empty()) {
                    p = static_cast<uint32_t>(fnv1a(records.front().key) % n);  // same key -> same partition
                } else {
                    p = static_cast<uint32_t>(roundRobin_++ % n);
                }
                Partition& part = logs_.partition(topic, p);

                const bool all = (acks == kAcksAll);
                if (all) {
                    const size_t isr = part.inSyncReplicaCount(nowMillis());
                    if (isr < cfg_.minInsyncReplicas) {
                        throw KafkaError(ErrorCode::NotEnoughReplicas, "in-sync replicas: " + std::to_string(isr) +
                                                                           ", required: " +
                                                                           std::to_string(cfg_.minInsyncReplicas));
                    }
                }
                uint64_t base;
                if (idempotent) {
                    const auto res = part.appendIdempotent(producerId, sequence, records, nowMillis());
                    base = res.baseOffset;  // a duplicate still waits below until it is committed
                } else {
                    base = part.append(records, nowMillis());
                }
                notifyNewData();
                if (all && !part.waitForHighWatermark(base + records.size(), cfg_.ackTimeoutMs,
                                                      [this] { return running_.load() && isLeaderNow(); })) {
                    throw KafkaError(ErrorCode::RequestTimedOut,
                                     "written to leader at offset " + std::to_string(base) +
                                         " but not confirmed by all in-sync replicas");
                }
                w.u32(p);
                w.u64(base);
                break;
            }
            case ApiKey::Fetch: {
                const std::string topic = r.str();
                const uint32_t p = r.u32();
                const uint64_t offset = r.u64();
                const uint32_t maxBytes = std::min(r.u32(), kMaxFetchBytes);
                const FetchSlice s = logs_.partition(topic, p).slice(offset, maxBytes, /*upToLogEnd=*/false);
                w.u64(s.highWatermark);
                w.u64(s.logStartOffset);
                w.u32(static_cast<uint32_t>(s.range.length));
                // Record bytes go out with sendfile(), straight from the page cache.
                simple.file(s.segment, s.range.position, s.range.length);
                break;
            }
            case ApiKey::ReplicaFetch:
                handleReplicaFetch(r, body);
                break;
            case ApiKey::Vote:
                if (!cfg_.clustered()) throw KafkaError(ErrorCode::InvalidRequest, "not a clustered broker");
                handleVote(r, w);
                break;
            case ApiKey::Heartbeat:
                if (!cfg_.clustered()) throw KafkaError(ErrorCode::InvalidRequest, "not a clustered broker");
                handleHeartbeat(r, w);
                break;
            case ApiKey::LeaderInfo:
                handleLeaderInfo(w);
                break;
            case ApiKey::LeaderEpochs:
                handleLeaderEpochs(r, w);
                break;
            case ApiKey::ListOffsets: {
                const std::string topic = r.str();
                const uint32_t p = r.u32();
                Partition& part = logs_.partition(topic, p);
                w.u64(part.logStartOffset());
                w.u64(part.highWatermark(nowMillis()));
                w.u64(part.logEndOffset());
                break;
            }
            case ApiKey::CommitOffset: {
                requireLeader();
                const std::string group = r.str();
                const std::string topic = r.str();
                const uint32_t p = r.u32();
                const uint64_t offset = r.u64();
                if (!isValidName(group)) throw KafkaError(ErrorCode::InvalidName, "invalid group name");
                logs_.partition(topic, p);  // validates topic and partition
                offsets_.commit(group, topic, p, offset);
                break;
            }
            case ApiKey::FetchOffset: {
                const std::string group = r.str();
                const std::string topic = r.str();
                const uint32_t p = r.u32();
                const auto offset = offsets_.fetch(group, topic, p);
                if (!offset) throw KafkaError(ErrorCode::OffsetNotFound, group);
                w.u64(*offset);
                break;
            }
            case ApiKey::Metadata: {
                const auto topics = logs_.topics();
                w.u32(static_cast<uint32_t>(topics.size()));
                for (const auto& [name, parts] : topics) {
                    w.str(name);
                    w.u32(parts);
                }
                break;
            }
            default:
                throw KafkaError(ErrorCode::InvalidRequest, "unknown api key");
        }
        if (api != ApiKey::ReplicaFetch) body = simple.finish();
    } catch (const KafkaError& e) {
        code = e.code();
        message = e.detail();
    } catch (const DecodeError& e) {
        code = ErrorCode::InvalidRequest;
        message = e.what();
    } catch (const std::exception& e) {
        code = ErrorCode::Internal;
        message = e.what();
        std::cerr << "internal error: " << e.what() << "\n";
    }

    ByteWriter head;
    head.u32(0);  // frame length, patched below
    head.u32(correlationId);
    head.u16(static_cast<uint16_t>(code));
    Response resp;
    if (code == ErrorCode::None) {
        resp.addBytes(head.buffer());
        for (auto& ch : body.chunks) {
            if (ch.file) resp.addFile(std::move(ch.file), ch.filePos, ch.fileLen);
            else resp.addBytes(ch.bytes);
        }
    } else {
        head.str(message.substr(0, 1000));
        resp.addBytes(head.buffer());
    }
    const uint64_t frameLen = resp.size() - 4;
    auto& first = resp.chunks.front().bytes;
    for (int i = 0; i < 4; ++i) first[i] = static_cast<uint8_t>(frameLen >> (8 * (3 - i)));
    return resp;
}

}  // namespace kestrel
