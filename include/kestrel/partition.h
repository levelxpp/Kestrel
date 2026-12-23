#pragma once
// A partition = an ordered list of segments in one directory. Only the last segment
// (the "active" one) is written; it is rolled when it exceeds segmentBytes.
//
// Replication bookkeeping also lives here:
//   LEO (log end offset)  = next offset to be written on this broker
//   HW  (high watermark)  = offsets below it are on every in-sync replica ("committed")
// Consumers only see records below the HW; followers fetch up to the LEO.

#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <vector>

#include "kestrel/record.h"
#include "kestrel/segment.h"

namespace kestrel {

struct PartitionConfig {
    uint64_t segmentBytes = 64ull * 1024 * 1024;  // roll to a new segment after this size
    size_t indexIntervalBytes = 4096;             // add a sparse index entry every N bytes
    uint32_t flushEveryMessages = 0;              // fdatasync after N messages (0 = leave to the OS)
    int64_t replicaLagMs = 10000;                 // a follower not caught up for this long leaves the ISR
                                                  // (keep it well above the follower long-poll time)
    bool followerMode = false;                    // HW is dictated by the leader, not computed locally
};

// A zero-copy fetch result: a byte range inside one segment file plus watermarks.
struct FetchSlice {
    std::shared_ptr<Segment> segment;  // keeps the file open even if retention deletes it
    Segment::Range range;
    uint64_t highWatermark = 0;
    uint64_t logStartOffset = 0;
    uint64_t logEndOffset = 0;
};

class Partition {
public:
    Partition(std::filesystem::path dir, PartitionConfig config);

    // Appends a batch atomically (consecutive offsets). Returns the first offset.
    uint64_t append(const std::vector<Record>& records, int64_t timestamp);

    // Follower path: appends records exactly as encoded by the leader. Returns the count.
    size_t appendRaw(const uint8_t* data, size_t n);

    // Locates the next chunk of records starting at `offset` (within a single segment).
    // Consumers are limited to the high watermark; replicas (upToLogEnd) read up to the LEO.
    // Throws KafkaError(OffsetOutOfRange) if offset < log start or offset > LEO.
    FetchSlice slice(uint64_t offset, size_t maxBytes, bool upToLogEnd, bool mustReturnOne = true) const;

    // Convenience (tests/tools): decoded records from `offset` up to the LEO, across segments.
    std::vector<StoredRecord> read(uint64_t offset, size_t maxBytes) const;

    // ---- replication ----
    // Leader side: a follower fetched from `fetchOffset`, so it has every record below it.
    // seedOnly: a new partition starts with known followers in its ISR, before they have fetched it.
    void recordReplicaFetch(uint32_t replicaId, uint64_t fetchOffset, int64_t nowMs, bool seedOnly = false);
    size_t inSyncReplicaCount(int64_t nowMs) const;  // includes the leader itself
    size_t replicasThatFetched() const;               // followers that know this partition exists
    uint64_t highWatermark(int64_t nowMs) const;
    // Blocks until HW >= target (acks=all). Returns false on timeout, or as soon as
    // `keepWaiting` returns false (broker shutting down, or no longer the leader).
    bool waitForHighWatermark(uint64_t target, int64_t timeoutMs,
                              const std::function<bool()>& keepWaiting = nullptr);
    // Follower side: adopt the leader's high watermark.
    void setLeaderHighWatermark(uint64_t hw);
    // Follower side: drop all local data and restart the log at `offset` (leader deleted
    // data we never fetched, so we cannot continue from our current end).
    void resetTo(uint64_t offset);
    // Drops records with offset >= `offset` (divergent tail after a leader change).
    // Returns the number of records removed.
    uint64_t truncateTo(uint64_t offset);

    // ---- leader election support ----
    // Switches between follower behaviour (HW dictated by the leader) and leader behaviour.
    void setFollowerMode(bool follower);
    // New leader: assume these replicas are in sync at `logEnd` until they fetch (Kafka-style),
    // so the HW does not jump ahead of what they have, and no dead replica is waited for.
    void seedReplicas(const std::vector<uint32_t>& ids, uint64_t logEnd, int64_t nowMs);
    uint64_t highWatermarkUnlocked() const;  // last computed HW, no refresh

    // Leader-epoch cache: (epoch, first offset written in that epoch), persisted next to the log.
    // Lets a returning ex-leader find where its log diverged from the new leader's.
    using EpochEntry = std::pair<uint64_t, uint64_t>;
    std::vector<EpochEntry> epochs() const;
    void assignEpoch(uint64_t epoch);                   // leader: epoch starts at the current LEO
    void replaceEpochs(std::vector<EpochEntry> entries);  // follower: adopt the leader's cache
    uint64_t lastEpoch() const;                         // 0 = none

    // ---- idempotent producers ----
    // Last batch per producer id: retries of it are answered with its original offset instead
    // of being written twice. Followers receive the entries with the records they fetch, so a
    // new leader keeps deduplicating after a failover.
    struct ProducerEntry {
        uint64_t producerId = 0;
        uint32_t sequence = 0;
        uint64_t baseOffset = 0;
        uint64_t lastOffset = 0;
    };
    struct IdempotentAppend {
        uint64_t baseOffset = 0;
        bool duplicate = false;
    };
    // Throws KafkaError(OutOfOrderSequence) if `sequence` skips ahead or goes back further than
    // the last batch.
    IdempotentAppend appendIdempotent(uint64_t producerId, uint32_t sequence, const std::vector<Record>& records,
                                      int64_t timestamp);
    std::vector<ProducerEntry> producerEntriesIn(uint64_t fromOffset, uint64_t toOffset) const;
    void applyProducerEntries(const std::vector<ProducerEntry>& entries);
    size_t producerCount() const;

    // ---- retention ----
    // Deletes the oldest inactive segments while the partition is larger than retentionBytes
    // or a segment's newest record is older than retentionMs. Negative values disable a rule.
    size_t enforceRetention(int64_t retentionBytes, int64_t retentionMs, int64_t nowMs);

    uint64_t logStartOffset() const;
    uint64_t logEndOffset() const;
    uint64_t sizeBytes() const;
    size_t segmentCount() const;
    uint64_t recoveredTruncatedBytes() const { return truncatedOnOpen_; }
    void flush();

private:
    struct ReplicaState {
        uint64_t logEnd = 0;           // follower's LEO, as reported by its last fetch
        uint64_t leaderEndAtLastFetch = 0;
        int64_t lastCaughtUpMs = 0;    // last time it had everything the leader had at its previous fetch
        bool fetched = false;          // has actually fetched this partition (not just seeded)
    };

    Segment& active() { return *segments_.back(); }
    size_t segmentIndexFor(uint64_t offset) const;
    void rollIfNeeded();
    void afterAppend(size_t count);
    bool inSync(const ReplicaState& r, int64_t nowMs) const;
    uint64_t computeHighWatermark(int64_t nowMs) const;  // requires mu_
    void refreshHighWatermark(int64_t nowMs) const;      // requires mu_; monotonic

    std::filesystem::path dir_;
    PartitionConfig cfg_;
    mutable std::mutex mu_;
    mutable std::condition_variable hwChanged_;
    std::vector<std::shared_ptr<Segment>> segments_;
    std::map<uint32_t, ReplicaState> replicas_;
    mutable uint64_t hw_ = 0;
    uint64_t leaderHw_ = 0;
    uint32_t unflushed_ = 0;
    uint64_t truncatedOnOpen_ = 0;
    std::vector<EpochEntry> epochs_;
    void persistEpochs() const;  // requires mu_
    std::map<uint64_t, ProducerEntry> producers_;
    int64_t producersSavedMs_ = 0;
    bool producersDirty_ = false;
    void maybePersistProducers(bool force);  // requires mu_
};

int64_t nowMillis();

}  // namespace kestrel
