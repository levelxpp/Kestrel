#pragma once
// Committed consumer-group offsets, persisted to a single file.
// Each commit rewrites the file atomically (write temp file, fsync, rename).

#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>

namespace kestrel {

class OffsetStore {
public:
    explicit OffsetStore(std::filesystem::path file);

    void commit(const std::string& group, const std::string& topic, uint32_t partition, uint64_t offset);
    std::optional<uint64_t> fetch(const std::string& group, const std::string& topic, uint32_t partition) const;

private:
    using Key = std::tuple<std::string, std::string, uint32_t>;
    void persistLocked() const;

    std::filesystem::path file_;
    mutable std::mutex mu_;
    std::map<Key, uint64_t> offsets_;
};

}  // namespace kestrel
