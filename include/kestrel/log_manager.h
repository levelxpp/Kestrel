#pragma once
// Owns all topics. On disk each partition is a directory "<dataDir>/<topic>-<partition>".

#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "kestrel/partition.h"

namespace kestrel {

// Topic and group names: 1-200 chars of [A-Za-z0-9._-], not "." or "..".
bool isValidName(const std::string& name);

class LogManager {
public:
    LogManager(std::filesystem::path dataDir, PartitionConfig config);

    void createTopic(const std::string& topic, uint32_t partitions);  // throws TopicExists / InvalidName
    Partition& partition(const std::string& topic, uint32_t partition);  // throws UnknownTopic / UnknownPartition
    uint32_t partitionCount(const std::string& topic) const;            // throws UnknownTopic
    std::vector<std::pair<std::string, uint32_t>> topics() const;
    // Every partition, e.g. for retention sweeps. Pointers stay valid (topics are never deleted).
    std::vector<Partition*> allPartitions() const;
    void flushAll();
    // Leader election: switch every partition (and partitions created later) to follower/leader mode.
    void setFollowerMode(bool follower);

    const std::filesystem::path& dataDir() const { return dataDir_; }

private:
    std::filesystem::path partitionDir(const std::string& topic, uint32_t p) const;

    std::filesystem::path dataDir_;
    PartitionConfig cfg_;
    mutable std::shared_mutex mu_;
    // Topics are never deleted, so Partition references stay valid for the broker's lifetime.
    std::map<std::string, std::vector<std::unique_ptr<Partition>>> topics_;
};

}  // namespace kestrel
