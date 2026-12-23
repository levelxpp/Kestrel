#include "kestrel/partition.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <fstream>
#include <iostream>

#include "kestrel/protocol.h"
#include "kestrel/record_codec.h"

namespace kestrel {
namespace fs = std::filesystem;

int64_t nowMillis() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

namespace {

bool parseBaseOffset(const std::string& stem, uint64_t& out) {
    if (stem.size() != 20 || !std::all_of(stem.begin(), stem.end(), [](unsigned char c) { return std::isdigit(c); })) {
        return false;
    }
    out = std::stoull(stem);
    return true;
}

}  // namespace

Partition::Partition(fs::path dir, PartitionConfig config) : dir_(std::move(dir)), cfg_(config) {
    fs::create_directories(dir_);

    std::vector<uint64_t> bases;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        if (!entry.is_regular_file() || entry.path().extension() != ".log") continue;
        uint64_t base = 0;
        if (parseBaseOffset(entry.path().stem().string(), base)) bases.push_back(base);
    }
    std::sort(bases.begin(), bases.end());
    if (bases.empty()) bases.push_back(0);

    for (size_t i = 0; i < bases.size(); ++i) {
        const bool isActive = (i + 1 == bases.size());
        // Only the active segment can have a torn tail, so only it gets a full CRC scan.
        segments_.push_back(std::make_shared<Segment>(dir_, bases[i], cfg_.indexIntervalBytes, isActive));
        truncatedOnOpen_ += segments_.back()->truncatedBytes();
    }
    for (size_t i = 0; i + 1 < segments_.size(); ++i) {
        if (segments_[i]->nextOffset() != segments_[i + 1]->baseOffset()) {
            std::cerr << "warning: offset gap in " << dir_ << " between segments " << segments_[i]->baseOffset()
                      << " and " << segments_[i + 1]->baseOffset() << "\n";
        }
    }
    // Without replicas everything on disk is committed. A restarted follower starts at 0 and
    // learns the real HW from the leader on its first fetch.
    hw_ = cfg_.followerMode ? 0 : segments_.back()->nextOffset();

    std::ifstream in(dir_ / "leader-epochs");
    uint64_t e = 0, start = 0;
    while (in >> e >> start) epochs_.emplace_back(e, start);

    std::ifstream ps(dir_ / "producer-state");
    ProducerEntry pe;
    const uint64_t leo = segments_.back()->nextOffset();
    while (ps >> pe.producerId >> pe.sequence >> pe.baseOffset >> pe.lastOffset) {
        if (pe.lastOffset < leo) producers_[pe.producerId] = pe;  // never trust state past our log
    }
}

void Partition::maybePersistProducers(bool force) {
    if (!producersDirty_) return;
    const int64_t now = nowMillis();
    if (!force && now - producersSavedMs_ < 1000) return;  // snapshot at most once a second
    const fs::path tmp = dir_ / "producer-state.tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        for (const auto& [id, p] : producers_)
            out << p.producerId << " " << p.sequence << " " << p.baseOffset << " " << p.lastOffset << "\n";
    }
    fs::rename(tmp, dir_ / "producer-state");
    producersSavedMs_ = now;
    producersDirty_ = false;
}

Partition::IdempotentAppend Partition::appendIdempotent(uint64_t producerId, uint32_t sequence,
                                                        const std::vector<Record>& records, int64_t timestamp) {
    if (records.empty()) throw KafkaError(ErrorCode::InvalidRequest, "empty batch");
    std::lock_guard lock(mu_);
    auto it = producers_.find(producerId);
    if (it != producers_.end()) {
        const ProducerEntry& last = it->second;
        if (sequence == last.sequence) return {last.baseOffset, true};  // a retry: already written
        if (sequence != last.sequence + 1) {
            throw KafkaError(ErrorCode::OutOfOrderSequence, "expected sequence " + std::to_string(last.sequence + 1) +
                                                                ", got " + std::to_string(sequence));
        }
    }
    rollIfNeeded();
    const uint64_t first = active().appendBatch(records, timestamp);
    producers_[producerId] = {producerId, sequence, first, first + records.size() - 1};
    producersDirty_ = true;
    afterAppend(records.size());
    return {first, false};
}

std::vector<Partition::ProducerEntry> Partition::producerEntriesIn(uint64_t fromOffset, uint64_t toOffset) const {
    std::lock_guard lock(mu_);
    std::vector<ProducerEntry> out;
    for (const auto& [id, p] : producers_) {
        if (p.lastOffset >= fromOffset && p.lastOffset < toOffset) out.push_back(p);
    }
    return out;
}

void Partition::applyProducerEntries(const std::vector<ProducerEntry>& entries) {
    if (entries.empty()) return;
    std::lock_guard lock(mu_);
    const uint64_t leo = segments_.back()->nextOffset();
    for (const auto& p : entries) {
        if (p.lastOffset >= leo) continue;  // its records are not here (yet)
        auto it = producers_.find(p.producerId);
        if (it == producers_.end() || it->second.lastOffset < p.lastOffset) producers_[p.producerId] = p;
    }
    producersDirty_ = true;
    maybePersistProducers(false);
}

size_t Partition::producerCount() const {
    std::lock_guard lock(mu_);
    return producers_.size();
}

void Partition::persistEpochs() const {
    const fs::path tmp = dir_ / "leader-epochs.tmp";
    {
        std::ofstream out(tmp, std::ios::trunc);
        for (const auto& [e, s] : epochs_) out << e << " " << s << "\n";
    }
    fs::rename(tmp, dir_ / "leader-epochs");
}

std::vector<Partition::EpochEntry> Partition::epochs() const {
    std::lock_guard lock(mu_);
    return epochs_;
}

uint64_t Partition::lastEpoch() const {
    std::lock_guard lock(mu_);
    return epochs_.empty() ? 0 : epochs_.back().first;
}

void Partition::assignEpoch(uint64_t epoch) {
    std::lock_guard lock(mu_);
    if (!epochs_.empty() && epochs_.back().first >= epoch) return;
    const uint64_t leo = segments_.back()->nextOffset();
    // An earlier epoch that wrote nothing is superseded by this one.
    while (!epochs_.empty() && epochs_.back().second >= leo) epochs_.pop_back();
    epochs_.emplace_back(epoch, leo);
    persistEpochs();
}

void Partition::replaceEpochs(std::vector<EpochEntry> entries) {
    std::lock_guard lock(mu_);
    const uint64_t leo = segments_.back()->nextOffset();
    // Keep only epochs that start inside our log (later ones will be learned when we get there,
    // and a later sync refreshes the cache).
    while (entries.size() > 1 && entries.back().second > leo) entries.pop_back();
    epochs_ = std::move(entries);
    persistEpochs();
}

void Partition::setFollowerMode(bool follower) {
    std::lock_guard lock(mu_);
    if (cfg_.followerMode == follower) return;
    if (follower) {
        leaderHw_ = hw_;
        replicas_.clear();
    }
    cfg_.followerMode = follower;
    refreshHighWatermark(nowMillis());
}

void Partition::seedReplicas(const std::vector<uint32_t>& ids, uint64_t logEnd, int64_t nowMs) {
    std::lock_guard lock(mu_);
    replicas_.clear();
    const uint64_t leo = segments_.back()->nextOffset();
    for (uint32_t id : ids) {
        ReplicaState r;
        r.logEnd = std::min(logEnd, leo);
        r.leaderEndAtLastFetch = 0;
        r.lastCaughtUpMs = nowMs;
        replicas_[id] = r;
    }
    refreshHighWatermark(nowMs);
}

uint64_t Partition::highWatermarkUnlocked() const {
    std::lock_guard lock(mu_);
    return hw_;
}

uint64_t Partition::truncateTo(uint64_t offset) {
    std::lock_guard lock(mu_);
    const uint64_t leo = segments_.back()->nextOffset();
    if (offset >= leo) return 0;
    if (offset < segments_.front()->baseOffset()) {
        for (auto& seg : segments_) seg->removeFiles();
        segments_.clear();
        segments_.push_back(std::make_shared<Segment>(dir_, offset, cfg_.indexIntervalBytes, true));
    } else {
        while (segments_.size() > 1 && segments_.back()->baseOffset() >= offset) {
            if (segments_.back()->baseOffset() == offset && segments_.size() == 1) break;
            segments_.back()->removeFiles();
            segments_.pop_back();
        }
        segments_.back()->truncateTo(offset);
    }
    while (!epochs_.empty() && epochs_.back().second > offset) epochs_.pop_back();
    persistEpochs();
    for (auto it = producers_.begin(); it != producers_.end();) {
        if (it->second.lastOffset >= offset) it = producers_.erase(it);  // that batch is gone
        else ++it;
    }
    producersDirty_ = true;
    maybePersistProducers(true);
    if (cfg_.followerMode) leaderHw_ = std::min(leaderHw_, offset);
    hw_ = std::min(hw_, offset);
    unflushed_ = 0;
    return leo - offset;
}

void Partition::rollIfNeeded() {
    if (active().sizeBytes() < cfg_.segmentBytes) return;
    active().flush();  // a rolled segment is immutable, so make it durable now
    segments_.push_back(std::make_shared<Segment>(dir_, active().nextOffset(), cfg_.indexIntervalBytes, true));
}

void Partition::afterAppend(size_t count) {
    maybePersistProducers(false);
    unflushed_ += static_cast<uint32_t>(count);
    if (cfg_.flushEveryMessages > 0 && unflushed_ >= cfg_.flushEveryMessages) {
        active().flush();
        unflushed_ = 0;
    }
    refreshHighWatermark(nowMillis());
}

uint64_t Partition::append(const std::vector<Record>& records, int64_t timestamp) {
    if (records.empty()) throw KafkaError(ErrorCode::InvalidRequest, "empty batch");
    std::lock_guard lock(mu_);
    rollIfNeeded();
    const uint64_t first = active().appendBatch(records, timestamp);
    afterAppend(records.size());
    return first;
}

size_t Partition::appendRaw(const uint8_t* data, size_t n) {
    if (n == 0) return 0;
    std::lock_guard lock(mu_);
    rollIfNeeded();
    const size_t count = active().appendRaw(data, n);
    afterAppend(count);
    return count;
}

size_t Partition::segmentIndexFor(uint64_t offset) const {
    auto it = std::upper_bound(segments_.begin(), segments_.end(), offset,
                               [](uint64_t off, const std::shared_ptr<Segment>& s) { return off < s->baseOffset(); });
    return it == segments_.begin() ? 0 : static_cast<size_t>(it - segments_.begin()) - 1;
}

FetchSlice Partition::slice(uint64_t offset, size_t maxBytes, bool upToLogEnd, bool mustReturnOne) const {
    std::lock_guard lock(mu_);
    refreshHighWatermark(nowMillis());
    FetchSlice s;
    s.logStartOffset = segments_.front()->baseOffset();
    s.logEndOffset = segments_.back()->nextOffset();
    s.highWatermark = hw_;
    if (offset < s.logStartOffset || offset > s.logEndOffset) {
        throw KafkaError(ErrorCode::OffsetOutOfRange, "offset " + std::to_string(offset) + " not in [" +
                                                          std::to_string(s.logStartOffset) + ", " +
                                                          std::to_string(s.logEndOffset) + "]");
    }
    const uint64_t limit = upToLogEnd ? s.logEndOffset : s.highWatermark;
    const auto& seg = segments_[segmentIndexFor(offset)];
    s.range = seg->locate(offset, limit, maxBytes, mustReturnOne);
    s.segment = seg;
    return s;
}

std::vector<StoredRecord> Partition::read(uint64_t offset, size_t maxBytes) const {
    std::vector<StoredRecord> out;
    std::vector<uint8_t> buf;
    size_t used = 0;
    while (used < maxBytes) {
        const FetchSlice s = slice(offset, maxBytes - used, true, out.empty());
        if (s.range.empty()) break;
        buf.clear();
        s.segment->readRange(s.range, buf);
        decodeRecords(buf.data(), buf.size(), out);
        used += s.range.length;
        offset = s.range.endOffset;
    }
    return out;
}

// ---------------- replication ----------------

bool Partition::inSync(const ReplicaState& r, int64_t nowMs) const {
    return nowMs - r.lastCaughtUpMs <= cfg_.replicaLagMs;
}

void Partition::recordReplicaFetch(uint32_t replicaId, uint64_t fetchOffset, int64_t nowMs, bool seedOnly) {
    std::lock_guard lock(mu_);
    const uint64_t leo = segments_.back()->nextOffset();
    auto [it, inserted] = replicas_.try_emplace(replicaId);
    ReplicaState& r = it->second;
    r.logEnd = std::min(fetchOffset, leo);
    if (!seedOnly) r.fetched = true;
    // Same rule as Kafka: a follower counts as caught up if it now has everything the leader
    // had when the follower made its *previous* fetch. Under steady load the follower is
    // always slightly behind the current LEO, so comparing with the current LEO would kick
    // every follower out of the ISR.
    if (inserted ? fetchOffset >= leo : fetchOffset >= r.leaderEndAtLastFetch) r.lastCaughtUpMs = nowMs;
    r.leaderEndAtLastFetch = leo;
    refreshHighWatermark(nowMs);
}

size_t Partition::replicasThatFetched() const {
    std::lock_guard lock(mu_);
    size_t n = 0;
    for (const auto& [id, r] : replicas_) n += r.fetched ? 1 : 0;
    return n;
}

size_t Partition::inSyncReplicaCount(int64_t nowMs) const {
    std::lock_guard lock(mu_);
    size_t n = 1;  // the leader
    for (const auto& [id, r] : replicas_) n += inSync(r, nowMs) ? 1 : 0;
    return n;
}

uint64_t Partition::computeHighWatermark(int64_t nowMs) const {
    const uint64_t leo = segments_.back()->nextOffset();
    if (cfg_.followerMode) return std::min(leaderHw_, leo);
    uint64_t hw = leo;
    for (const auto& [id, r] : replicas_) {
        if (inSync(r, nowMs)) hw = std::min(hw, r.logEnd);
    }
    return hw;
}

void Partition::refreshHighWatermark(int64_t nowMs) const {
    const uint64_t hw = computeHighWatermark(nowMs);
    if (cfg_.followerMode) {
        hw_ = hw;  // follower may be reset by the leader, so its HW can move backwards
    } else if (hw > hw_) {
        hw_ = hw;  // leader HW never decreases
        hwChanged_.notify_all();
    }
}

uint64_t Partition::highWatermark(int64_t nowMs) const {
    std::lock_guard lock(mu_);
    refreshHighWatermark(nowMs);
    return hw_;
}

bool Partition::waitForHighWatermark(uint64_t target, int64_t timeoutMs, const std::function<bool()>& keepWaiting) {
    std::unique_lock lock(mu_);
    const int64_t deadline = nowMillis() + timeoutMs;
    while (true) {
        const int64_t now = nowMillis();
        // Re-evaluated on every wakeup so a follower that falls out of the ISR
        // unblocks waiters once the lag timeout passes.
        refreshHighWatermark(now);
        if (hw_ >= target) return true;
        if (now >= deadline) return false;
        if (keepWaiting && !keepWaiting()) return false;
        hwChanged_.wait_for(lock, std::chrono::milliseconds(std::min<int64_t>(deadline - now, 50)));
    }
}

void Partition::setLeaderHighWatermark(uint64_t hw) {
    std::lock_guard lock(mu_);
    leaderHw_ = hw;
    refreshHighWatermark(nowMillis());
}

void Partition::resetTo(uint64_t offset) {
    std::lock_guard lock(mu_);
    for (auto& seg : segments_) seg->removeFiles();
    segments_.clear();
    segments_.push_back(std::make_shared<Segment>(dir_, offset, cfg_.indexIntervalBytes, true));
    unflushed_ = 0;
    refreshHighWatermark(nowMillis());
}

// ---------------- retention ----------------

size_t Partition::enforceRetention(int64_t retentionBytes, int64_t retentionMs, int64_t nowMs) {
    std::lock_guard lock(mu_);
    refreshHighWatermark(nowMs);  // the ISR may have shrunk since the last request
    uint64_t total = 0;
    for (const auto& s : segments_) total += s->sizeBytes();

    size_t deleted = 0;
    while (segments_.size() > 1) {  // never delete the active segment
        const auto& oldest = segments_.front();
        const bool tooBig =
            retentionBytes >= 0 && total - oldest->sizeBytes() >= static_cast<uint64_t>(retentionBytes);
        const bool tooOld = retentionMs >= 0 && oldest->maxTimestamp() < nowMs - retentionMs;
        // Never delete data a consumer is not yet allowed to see.
        const bool committed = oldest->nextOffset() <= hw_ || cfg_.followerMode;
        if (!(tooBig || tooOld) || !committed) break;
        total -= oldest->sizeBytes();
        oldest->removeFiles();  // in-flight readers keep the open fd via shared_ptr
        segments_.erase(segments_.begin());
        ++deleted;
    }
    return deleted;
}

uint64_t Partition::logStartOffset() const {
    std::lock_guard lock(mu_);
    return segments_.front()->baseOffset();
}

uint64_t Partition::logEndOffset() const {
    std::lock_guard lock(mu_);
    return segments_.back()->nextOffset();
}

uint64_t Partition::sizeBytes() const {
    std::lock_guard lock(mu_);
    uint64_t total = 0;
    for (const auto& s : segments_) total += s->sizeBytes();
    return total;
}

size_t Partition::segmentCount() const {
    std::lock_guard lock(mu_);
    return segments_.size();
}

void Partition::flush() {
    std::lock_guard lock(mu_);
    maybePersistProducers(true);
    active().flush();
    unflushed_ = 0;
}

}  // namespace kestrel
