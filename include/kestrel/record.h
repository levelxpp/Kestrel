#pragma once
#include <cstdint>
#include <string>

namespace kestrel {

// What a producer sends.
struct Record {
    std::string key;
    std::string value;
};

// What is stored in the log and returned to consumers.
struct StoredRecord {
    uint64_t offset = 0;
    int64_t timestamp = 0;  // milliseconds since epoch, set by the broker
    std::string key;
    std::string value;
};

}  // namespace kestrel
