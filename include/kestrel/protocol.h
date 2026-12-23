#pragma once
// Wire protocol shared by broker and client.
//
// Every message on the socket is a frame:   [u32 length][payload]
// Request payload:   [u16 apiKey][u32 correlationId][body...]
// Response payload:  [u32 correlationId][u16 errorCode][body...]
//                    (on error, body = [str message])
//
// Strings ("str") are u16-length-prefixed, blobs ("bytes") are u32-length-prefixed,
// all integers are big-endian.

#include <cstdint>
#include <stdexcept>
#include <string>

namespace kestrel {

enum class ApiKey : uint16_t {
    CreateTopic = 1,   // str topic, u32 partitions                          -> (empty)
    Produce = 2,       // str topic, i32 partition(-1=auto), i16 acks(1 | -1=all), u32 n,
                       //   n x {bytes key, bytes value} [, u64 producerId, u32 sequence]
                       //                                                    -> u32 partition, u64 baseOffset
                       //   With a producer id (idempotent producer, explicit partition required) a
                       //   retried batch (same sequence) returns its original offset, unwritten.
    Fetch = 3,         // str topic, u32 partition, u64 offset, u32 maxBytes
                       //   -> u64 highWatermark, u64 logStartOffset, u32 nBytes, <raw records>
                       //   Raw records use the on-disk format (record_codec.h), so the broker
                       //   can send them straight from the segment file with sendfile().
    CommitOffset = 4,  // str group, str topic, u32 partition, u64 offset    -> (empty)
    FetchOffset = 5,   // str group, str topic, u32 partition                -> u64 offset
    Metadata = 6,      // (empty) -> u32 n, n x {str topic, u32 partitions}
    ListOffsets = 7,   // str topic, u32 partition -> u64 logStart, u64 highWatermark, u64 logEnd
    ReplicaFetch = 8,  // u32 replicaId, u64 epoch, u8 flags, u32 maxWaitMs, u32 maxBytesPerPartition,
                       //   u32 n, n x {str topic, u32 partition, u64 offset, u64 knownHighWatermark}
                       //   -> u32 n, n x {str topic, u32 partition, u16 error, u64 highWatermark,
                       //                  u64 logStartOffset, u32 nBytes, <raw records>,
                       //                  u32 m, m x {u64 producerId, u32 seq, u64 base, u64 last}}
                       //   One request covers every partition a follower replicates, reads up to
                       //   the log end (not the HW), and long-polls: if no partition has new data
                       //   and no HW moved past what the follower knows, the leader holds the
                       //   request for up to maxWaitMs.
                       //   epoch fences stale leaders/followers (FencedLeaderEpoch). flags bit 0 =
                       //   peer catch-up: a would-be candidate copying data from a peer before an
                       //   election; any broker serves it, without long-poll or ISR bookkeeping.

    // ---- leader election (Raft-style, see cluster.cpp) ----
    Vote = 9,          // u32 candidateId, u64 epoch, u64 lastEpoch, u32 n, n x {str topic, u32 partition, u64 logEnd}
                       //   -> u64 epoch, u8 granted
    Heartbeat = 10,    // u32 leaderId, u64 epoch, str host, u16 port -> u64 epoch
    LeaderInfo = 11,   // (empty) -> u64 epoch, u32 leaderId (0xffffffff = unknown), str host, u16 port,
                       //            u64 lastEpoch, u8 role (0 follower, 1 candidate, 2 leader)
    LeaderEpochs = 12, // u32 n, n x {str topic, u32 partition}
                       //   -> u32 n, n x {u16 error, u64 logEnd, u32 m, m x {u64 epoch, u64 startOffset}}
};

constexpr uint8_t kReplicaFetchPeerCatchUp = 1;
constexpr uint32_t kNoLeader = 0xffffffffu;

// Produce acknowledgement levels.
constexpr int16_t kAcksLeader = 1;  // reply once the leader has written the batch
constexpr int16_t kAcksAll = -1;    // reply once every in-sync replica has it (HW >= batch end)

enum class ErrorCode : uint16_t {
    None = 0,
    UnknownTopic = 1,
    UnknownPartition = 2,
    TopicExists = 3,
    InvalidRequest = 4,
    OffsetOutOfRange = 5,
    OffsetNotFound = 6,
    InvalidName = 7,
    RecordTooLarge = 8,
    NotLeader = 9,           // write sent to a follower
    NotEnoughReplicas = 10,  // acks=all but fewer than min.insync.replicas are in sync
    RequestTimedOut = 11,    // acks=all and replicas did not confirm in time (data IS on the leader)
    FencedLeaderEpoch = 12,  // request carried an older/newer leader epoch than this broker's
    OutOfOrderSequence = 13, // idempotent producer skipped or repeated an old sequence number
    Internal = 99,
};

const char* errorName(ErrorCode code);

// Limits
constexpr uint32_t kMaxFrameBytes = 16u * 1024 * 1024;   // max size of one frame on the wire
constexpr uint32_t kMaxRecordBytes = 1u * 1024 * 1024;   // max key + value size of one record
constexpr uint32_t kMaxBatchRecords = 100000;            // max records in one Produce request
constexpr uint32_t kMaxFetchBytes = 4u * 1024 * 1024;    // server-side cap on Fetch maxBytes
constexpr uint32_t kMaxReplicaFetchBytes = 8u * 1024 * 1024;  // cap on one ReplicaFetch response

// Error carrying a protocol error code. Thrown by the storage layer and by the client.
class KafkaError : public std::runtime_error {
public:
    KafkaError(ErrorCode code, const std::string& detail = "")
        : std::runtime_error(std::string(errorName(code)) + (detail.empty() ? "" : ": " + detail)),
          code_(code),
          detail_(detail) {}
    ErrorCode code() const { return code_; }
    const std::string& detail() const { return detail_; }

private:
    ErrorCode code_;
    std::string detail_;
};

// 64-bit FNV-1a: stable across compilers/platforms, used for key -> partition mapping.
uint64_t fnv1a(const std::string& s);

}  // namespace kestrel
