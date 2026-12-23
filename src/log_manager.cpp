#include "kestrel/log_manager.h"

#include <algorithm>
#include <cctype>
#include <mutex>
#include <set>

#include "kestrel/protocol.h"

namespace kestrel {
namespace fs = std::filesystem;

constexpr uint32_t kMaxPartitions = 1024;

bool isValidName(const std::string& name) {
    if (name.empty() || name.size() > 200 || name == "." || name == "..") return false;
    return std::all_of(name.begin(), name.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '.' || c == '_' || c == '-';
    });
}

LogManager::LogManager(fs::path dataDir, PartitionConfig config) : dataDir_(std::move(dataDir)), cfg_(config) {
    fs::create_directories(dataDir_);

    // Rediscover topics from directory names "<topic>-<n>".
    std::map<std::string, std::set<uint32_t>> found;
    for (const auto& entry : fs::directory_iterator(dataDir_)) {
        if (!entry.is_directory()) continue;
        const std::string name = entry.path().filename().string();
        const auto dash = name.rfind('-');
        if (dash == std::string::npos || dash == 0 || dash + 1 == name.size()) continue;
        const std::string topic = name.substr(0, dash);
        const std::string num = name.substr(dash + 1);
        if (!isValidName(topic) || num.size() > 4 ||
            !std::all_of(num.begin(), num.end(), [](unsigned char c) { return std::isdigit(c); })) {
            continue;
        }
        found[topic].insert(static_cast<uint32_t>(std::stoul(num)));
    }

    for (const auto& [topic, parts] : found) {
        const uint32_t count = *parts.rbegin() + 1;  // recreate any missing partition dirs
        auto& vec = topics_[topic];
        for (uint32_t p = 0; p < count; ++p) {
            vec.push_back(std::make_unique<Partition>(partitionDir(topic, p), cfg_));
        }
    }
}

fs::path LogManager::partitionDir(const std::string& topic, uint32_t p) const {
    return dataDir_ / (topic + "-" + std::to_string(p));
}

void LogManager::createTopic(const std::string& topic, uint32_t partitions) {
    if (!isValidName(topic)) throw KafkaError(ErrorCode::InvalidName, "invalid topic name '" + topic + "'");
    if (partitions == 0 || partitions > kMaxPartitions) {
        throw KafkaError(ErrorCode::InvalidRequest, "partitions must be in [1, 1024]");
    }

    std::unique_lock lock(mu_);
    if (topics_.count(topic)) throw KafkaError(ErrorCode::TopicExists, topic);
    std::vector<std::unique_ptr<Partition>> vec;
    for (uint32_t p = 0; p < partitions; ++p) {
        vec.push_back(std::make_unique<Partition>(partitionDir(topic, p), cfg_));
    }
    topics_.emplace(topic, std::move(vec));
}

Partition& LogManager::partition(const std::string& topic, uint32_t p) {
    std::shared_lock lock(mu_);
    auto it = topics_.find(topic);
    if (it == topics_.end()) throw KafkaError(ErrorCode::UnknownTopic, topic);
    if (p >= it->second.size()) {
        throw KafkaError(ErrorCode::UnknownPartition, topic + "-" + std::to_string(p));
    }
    return *it->second[p];
}

uint32_t LogManager::partitionCount(const std::string& topic) const {
    std::shared_lock lock(mu_);
    auto it = topics_.find(topic);
    if (it == topics_.end()) throw KafkaError(ErrorCode::UnknownTopic, topic);
    return static_cast<uint32_t>(it->second.size());
}

std::vector<std::pair<std::string, uint32_t>> LogManager::topics() const {
    std::shared_lock lock(mu_);
    std::vector<std::pair<std::string, uint32_t>> out;
    for (const auto& [name, parts] : topics_) out.emplace_back(name, static_cast<uint32_t>(parts.size()));
    return out;
}

std::vector<Partition*> LogManager::allPartitions() const {
    std::shared_lock lock(mu_);
    std::vector<Partition*> out;
    for (const auto& [name, parts] : topics_) {
        for (const auto& p : parts) out.push_back(p.get());
    }
    return out;
}

void LogManager::setFollowerMode(bool follower) {
    std::unique_lock lock(mu_);
    cfg_.followerMode = follower;
    for (auto& [name, parts] : topics_) {
        for (auto& p : parts) p->setFollowerMode(follower);
    }
}

void LogManager::flushAll() {
    std::shared_lock lock(mu_);
    for (auto& [name, parts] : topics_) {
        for (auto& p : parts) p->flush();
    }
}

}  // namespace kestrel
