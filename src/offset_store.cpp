#include "kestrel/offset_store.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <fstream>
#include <sstream>
#include <system_error>

#include "kestrel/fd.h"

namespace kestrel {
namespace fs = std::filesystem;

OffsetStore::OffsetStore(fs::path file) : file_(std::move(file)) {
    std::ifstream in(file_);
    std::string line;
    // Format: one "group<TAB>topic<TAB>partition<TAB>offset" per line.
    while (std::getline(in, line)) {
        std::istringstream ss(line);
        std::string group, topic, part, off;
        if (std::getline(ss, group, '\t') && std::getline(ss, topic, '\t') && std::getline(ss, part, '\t') &&
            std::getline(ss, off)) {
            try {
                offsets_[{group, topic, static_cast<uint32_t>(std::stoul(part))}] = std::stoull(off);
            } catch (const std::exception&) {
                // skip malformed line
            }
        }
    }
}

void OffsetStore::commit(const std::string& group, const std::string& topic, uint32_t partition, uint64_t offset) {
    std::lock_guard lock(mu_);
    offsets_[{group, topic, partition}] = offset;
    persistLocked();
}

std::optional<uint64_t> OffsetStore::fetch(const std::string& group, const std::string& topic,
                                           uint32_t partition) const {
    std::lock_guard lock(mu_);
    auto it = offsets_.find({group, topic, partition});
    if (it == offsets_.end()) return std::nullopt;
    return it->second;
}

void OffsetStore::persistLocked() const {
    std::string content;
    for (const auto& [key, off] : offsets_) {
        content += std::get<0>(key) + '\t' + std::get<1>(key) + '\t' + std::to_string(std::get<2>(key)) + '\t' +
                   std::to_string(off) + '\n';
    }

    const fs::path tmp = file_.string() + ".tmp";
    Fd fd(::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644));
    if (!fd.valid()) throw std::system_error(errno, std::generic_category(), "open offsets tmp");
    size_t done = 0;
    while (done < content.size()) {
        ssize_t w = ::write(fd.get(), content.data() + done, content.size() - done);
        if (w < 0) {
            if (errno == EINTR) continue;
            throw std::system_error(errno, std::generic_category(), "write offsets");
        }
        done += static_cast<size_t>(w);
    }
    ::fsync(fd.get());
    fd.reset();
    fs::rename(tmp, file_);  // atomic replace: readers see the old or the new file, never half
}

}  // namespace kestrel
