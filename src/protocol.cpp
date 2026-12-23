#include "kestrel/protocol.h"

namespace kestrel {

const char* errorName(ErrorCode code) {
    switch (code) {
        case ErrorCode::None: return "None";
        case ErrorCode::UnknownTopic: return "UnknownTopic";
        case ErrorCode::UnknownPartition: return "UnknownPartition";
        case ErrorCode::TopicExists: return "TopicExists";
        case ErrorCode::InvalidRequest: return "InvalidRequest";
        case ErrorCode::OffsetOutOfRange: return "OffsetOutOfRange";
        case ErrorCode::OffsetNotFound: return "OffsetNotFound";
        case ErrorCode::InvalidName: return "InvalidName";
        case ErrorCode::RecordTooLarge: return "RecordTooLarge";
        case ErrorCode::NotLeader: return "NotLeader";
        case ErrorCode::NotEnoughReplicas: return "NotEnoughReplicas";
        case ErrorCode::RequestTimedOut: return "RequestTimedOut";
        case ErrorCode::Internal: return "Internal";
        case ErrorCode::OutOfOrderSequence:
            return "OutOfOrderSequence";
        case ErrorCode::FencedLeaderEpoch:
            return "FencedLeaderEpoch";
    }
    return "Unknown";
}

uint64_t fnv1a(const std::string& s) {
    uint64_t h = 14695981039346656037ull;  // FNV-1a 64-bit offset basis
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ull;
    }
    return h;
}

}  // namespace kestrel
