#pragma once
// One segment of a partition's log: an append-only .log file plus a sparse .index file.
// Record format: see record_codec.h.
//
// .index entry layout: [u32 relativeOffset][u32 filePosition], one entry roughly every
// `indexIntervalBytes` of log data. A lookup binary-searches the index and then scans
// forward (reading only 16-byte headers) from the nearest preceding entry.
//
// Thread-safety: mutating calls and locate() must be serialised by the owning Partition.
// The bytes of a located Range are immutable, so they can be read (pread / sendfile)
// afterwards without any lock, even if the segment is deleted by retention meanwhile:
// segments are held by shared_ptr and the open file descriptor outlives the unlink.

#include <cstdint>
#include <filesystem>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "kestrel/fd.h"
#include "kestrel/record.h"

namespace kestrel {

class Segment {
public:
    // A contiguous byte range of whole records inside the .log file.
    struct Range {
        uint64_t position = 0;
        uint64_t length = 0;
        uint64_t firstOffset = 0;
        uint64_t endOffset = 0;  // exclusive
        bool empty() const { return length == 0; }
    };

    // fullRecovery = true: CRC-check every record, truncate a torn/corrupt tail, rebuild the index.
    // fullRecovery = false: trust the index and only scan after its last entry.
    Segment(const std::filesystem::path& dir, uint64_t baseOffset, size_t indexIntervalBytes, bool fullRecovery);

    Segment(const Segment&) = delete;
    Segment& operator=(const Segment&) = delete;

    // Encodes and appends records with consecutive offsets in one write. Returns the first offset.
    uint64_t appendBatch(const std::vector<Record>& records, int64_t timestamp);

    // Appends already-encoded records (e.g. received from a leader). Every record is validated:
    // offsets must continue from nextOffset() and CRCs must match. Returns the record count.
    size_t appendRaw(const uint8_t* data, size_t n);

    // Byte range of the records with offsets in [offset, limitOffset), at most ~maxBytes.
    // If mustReturnOne is set the first record is included even if it exceeds maxBytes.
    Range locate(uint64_t offset, uint64_t limitOffset, size_t maxBytes, bool mustReturnOne) const;

    // Appends the bytes of `range` to `out` (pread).
    void readRange(const Range& range, std::vector<uint8_t>& out) const;

    // Drops every record with offset >= `offset` (base <= offset <= nextOffset). Used to cut a
    // divergent tail after a leader change. Readers holding older ranges must not read past it.
    void truncateTo(uint64_t offset);

    void flush();        // fdatasync log + index
    void removeFiles();  // unlink log + index; open descriptors stay valid for in-flight readers

    int logFd() const { return logFd_.get(); }
    uint64_t baseOffset() const { return base_; }
    uint64_t nextOffset() const { return next_; }
    uint64_t sizeBytes() const { return size_; }
    int64_t maxTimestamp() const { return maxTimestamp_; }
    uint64_t truncatedBytes() const { return truncated_; }  // bytes discarded by recovery

    static std::string fileStem(uint64_t baseOffset);  // zero-padded, e.g. 00000000000000000042

private:
    void recover(bool fullRecovery);
    void loadIndex(uint64_t logSize);
    void rewriteIndexFile();
    void maybeAddIndexEntry(uint64_t offset, uint64_t position, std::vector<uint8_t>* fileBuf);
    void commitWrite(const std::vector<uint8_t>& log, const std::vector<uint8_t>& indexBuf, size_t indexEntriesBefore);

    std::filesystem::path logPath_;
    std::filesystem::path indexPath_;
    Fd logFd_;
    Fd indexFd_;

    uint64_t base_;
    uint64_t next_ = 0;
    uint64_t size_ = 0;
    uint64_t truncated_ = 0;
    int64_t maxTimestamp_ = std::numeric_limits<int64_t>::min();
    size_t indexInterval_;
    uint64_t bytesSinceIndex_ = 0;
    std::vector<std::pair<uint32_t, uint32_t>> index_;  // (relativeOffset, position)
};

}  // namespace kestrel
