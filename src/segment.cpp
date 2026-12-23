#include <stdexcept>
#include "kestrel/segment.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <system_error>

#include "kestrel/bytes.h"
#include "kestrel/record_codec.h"

namespace kestrel {
namespace fs = std::filesystem;

namespace {

constexpr size_t kIndexEntryBytes = 8;  // relOffset(4) + position(4)
// Positions are stored as u32 in the index, so a segment must stay below 4 GiB.
constexpr uint64_t kMaxSegmentFileBytes = std::numeric_limits<uint32_t>::max();
constexpr size_t kScanBufferBytes = 64 * 1024;

[[noreturn]] void throwErrno(const std::string& what) {
    throw std::system_error(errno, std::generic_category(), what);
}

Fd openFile(const fs::path& p) {
    Fd fd(::open(p.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644));
    if (!fd.valid()) throwErrno("open " + p.string());
    return fd;
}

uint64_t fileSize(int fd) {
    struct stat st{};
    if (::fstat(fd, &st) < 0) throwErrno("fstat");
    return static_cast<uint64_t>(st.st_size);
}

void preadFull(int fd, void* buf, size_t n, uint64_t pos) {
    auto* p = static_cast<uint8_t*>(buf);
    size_t got = 0;
    while (got < n) {
        ssize_t r = ::pread(fd, p + got, n - got, static_cast<off_t>(pos + got));
        if (r > 0) got += static_cast<size_t>(r);
        else if (r == 0) throw std::runtime_error("unexpected EOF in segment file");
        else if (errno != EINTR) throwErrno("pread");
    }
}

void pwriteFull(int fd, const void* buf, size_t n, uint64_t pos) {
    const auto* p = static_cast<const uint8_t*>(buf);
    size_t done = 0;
    while (done < n) {
        ssize_t w = ::pwrite(fd, p + done, n - done, static_cast<off_t>(pos + done));
        if (w >= 0) done += static_cast<size_t>(w);
        else if (errno != EINTR) throwErrno("pwrite");
    }
}

// Reads record headers through a 64 KiB window so a scan over many small records costs
// one pread per window instead of one per record.
class HeaderScanner {
public:
    HeaderScanner(int fd, uint64_t fileEnd) : fd_(fd), end_(fileEnd), buf_(kScanBufferBytes) {}

    bool headerAt(uint64_t pos, RecordHeader& h) {
        if (pos + kRecordHeaderBytes > end_) return false;
        if (pos < start_ || pos + kRecordHeaderBytes > start_ + len_) {
            start_ = pos;
            len_ = static_cast<size_t>(std::min<uint64_t>(buf_.size(), end_ - pos));
            preadFull(fd_, buf_.data(), len_, pos);
        }
        h = parseRecordHeader(buf_.data() + (pos - start_));
        return true;
    }

private:
    int fd_;
    uint64_t end_;
    std::vector<uint8_t> buf_;
    uint64_t start_ = 0;
    size_t len_ = 0;
};

}  // namespace

std::string Segment::fileStem(uint64_t baseOffset) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%020llu", static_cast<unsigned long long>(baseOffset));
    return buf;
}

Segment::Segment(const fs::path& dir, uint64_t baseOffset, size_t indexIntervalBytes, bool fullRecovery)
    : logPath_(dir / (fileStem(baseOffset) + ".log")),
      indexPath_(dir / (fileStem(baseOffset) + ".index")),
      logFd_(openFile(logPath_)),
      indexFd_(openFile(indexPath_)),
      base_(baseOffset),
      next_(baseOffset),
      indexInterval_(indexIntervalBytes) {
    recover(fullRecovery);
}

void Segment::loadIndex(uint64_t logSize) {
    index_.clear();
    const uint64_t isz = fileSize(indexFd_.get());
    if (isz == 0 || isz % kIndexEntryBytes != 0) return;

    std::vector<uint8_t> buf(isz);
    preadFull(indexFd_.get(), buf.data(), buf.size(), 0);
    ByteReader r(buf);
    for (uint64_t i = 0; i < isz / kIndexEntryBytes; ++i) {
        const uint32_t rel = r.u32();
        const uint32_t pos = r.u32();
        const bool monotonic = index_.empty() || (rel > index_.back().first && pos > index_.back().second);
        if (!monotonic || pos >= logSize || (index_.empty() && (rel != 0 || pos != 0))) {
            index_.clear();  // corrupt index: fall back to a full rebuild
            return;
        }
        index_.emplace_back(rel, pos);
    }
}

void Segment::maybeAddIndexEntry(uint64_t offset, uint64_t position, std::vector<uint8_t>* fileBuf) {
    if (!index_.empty() && bytesSinceIndex_ < indexInterval_) return;
    const auto rel = static_cast<uint32_t>(offset - base_);
    const auto pos = static_cast<uint32_t>(position);
    index_.emplace_back(rel, pos);
    bytesSinceIndex_ = 0;
    if (fileBuf) {
        ByteWriter w;
        w.u32(rel);
        w.u32(pos);
        fileBuf->insert(fileBuf->end(), w.buffer().begin(), w.buffer().end());
    }
}

void Segment::recover(bool fullRecovery) {
    const uint64_t logSize = fileSize(logFd_.get());
    uint64_t pos = 0;
    uint64_t next = base_;
    bytesSinceIndex_ = 0;

    if (!fullRecovery) loadIndex(logSize);
    if (fullRecovery || index_.empty()) {
        index_.clear();
    } else {
        // Resume from the last indexed record; everything before it is trusted.
        pos = index_.back().second;
        next = base_ + index_.back().first;
    }

    uint8_t hdr[kRecordHeaderBytes];
    std::vector<uint8_t> body;
    while (pos + kRecordHeaderBytes <= logSize) {
        preadFull(logFd_.get(), hdr, kRecordHeaderBytes, pos);
        const RecordHeader h = parseRecordHeader(hdr);
        if (h.offset != next || h.bodyLen < kMinBodyBytes || h.bodyLen > kMaxBodyBytes ||
            pos + kRecordHeaderBytes + h.bodyLen > logSize) {
            break;  // torn write or garbage
        }
        body.resize(h.bodyLen);
        preadFull(logFd_.get(), body.data(), body.size(), pos + kRecordHeaderBytes);
        int64_t ts = 0;
        if (!validateBody(body.data(), h.bodyLen, h.crc, &ts)) break;  // corrupted record

        maybeAddIndexEntry(next, pos, nullptr);
        const uint64_t recSize = kRecordHeaderBytes + h.bodyLen;
        bytesSinceIndex_ += recSize;
        maxTimestamp_ = std::max(maxTimestamp_, ts);
        pos += recSize;
        ++next;
    }

    if (pos < logSize) {
        // Discard everything after the last valid record (e.g. a crash mid-write).
        if (::ftruncate(logFd_.get(), static_cast<off_t>(pos)) < 0) throwErrno("ftruncate");
        truncated_ = logSize - pos;
    }
    size_ = pos;
    next_ = next;
    rewriteIndexFile();
}

void Segment::rewriteIndexFile() {
    ByteWriter w;
    w.reserve(index_.size() * kIndexEntryBytes);
    for (const auto& [rel, pos] : index_) {
        w.u32(rel);
        w.u32(pos);
    }
    if (::ftruncate(indexFd_.get(), 0) < 0) throwErrno("ftruncate index");
    if (w.size() > 0) pwriteFull(indexFd_.get(), w.buffer().data(), w.size(), 0);
}

void Segment::commitWrite(const std::vector<uint8_t>& log, const std::vector<uint8_t>& indexBuf,
                          size_t indexEntriesBefore) {
    // Log first, then index: after a crash in between, recovery rebuilds the index from the log.
    pwriteFull(logFd_.get(), log.data(), log.size(), size_);
    if (!indexBuf.empty()) {
        pwriteFull(indexFd_.get(), indexBuf.data(), indexBuf.size(), indexEntriesBefore * kIndexEntryBytes);
    }
    size_ += log.size();
}

uint64_t Segment::appendBatch(const std::vector<Record>& records, int64_t timestamp) {
    ByteWriter w;
    size_t estimate = 0;
    for (const auto& r : records) estimate += kRecordHeaderBytes + 16 + r.key.size() + r.value.size();
    w.reserve(estimate);

    const size_t indexBefore = index_.size();
    const uint64_t sinceIndexBefore = bytesSinceIndex_;
    std::vector<uint8_t> indexBuf;
    uint64_t offset = next_;
    for (const auto& r : records) {
        maybeAddIndexEntry(offset, size_ + w.size(), &indexBuf);
        const size_t before = w.size();
        encodeRecord(w, offset, timestamp, r.key, r.value);
        bytesSinceIndex_ += w.size() - before;
        ++offset;
    }

    if (size_ + w.size() > kMaxSegmentFileBytes) {
        index_.resize(indexBefore);
        bytesSinceIndex_ = sinceIndexBefore;
        throw std::runtime_error("segment would exceed 4 GiB; lower the segment size");
    }
    commitWrite(w.buffer(), indexBuf, indexBefore);
    const uint64_t first = next_;
    next_ = offset;
    maxTimestamp_ = std::max(maxTimestamp_, timestamp);
    return first;
}

size_t Segment::appendRaw(const uint8_t* data, size_t n) {
    const size_t indexBefore = index_.size();
    const uint64_t sinceIndexBefore = bytesSinceIndex_;
    std::vector<uint8_t> indexBuf;
    uint64_t offset = next_;
    int64_t maxTs = maxTimestamp_;
    try {
        size_t pos = 0;
        while (pos < n) {
            if (n - pos < kRecordHeaderBytes) throw DecodeError("truncated record header");
            const RecordHeader h = parseRecordHeader(data + pos);
            if (h.offset != offset) {
                throw DecodeError("expected offset " + std::to_string(offset) + ", got " + std::to_string(h.offset));
            }
            if (h.bodyLen < kMinBodyBytes || n - pos - kRecordHeaderBytes < h.bodyLen) {
                throw DecodeError("truncated record body");
            }
            int64_t ts = 0;
            if (!validateBody(data + pos + kRecordHeaderBytes, h.bodyLen, h.crc, &ts)) {
                throw DecodeError("record " + std::to_string(h.offset) + " failed CRC check");
            }
            maybeAddIndexEntry(offset, size_ + pos, &indexBuf);
            const size_t recSize = kRecordHeaderBytes + h.bodyLen;
            bytesSinceIndex_ += recSize;
            maxTs = std::max(maxTs, ts);
            pos += recSize;
            ++offset;
        }
        if (size_ + n > kMaxSegmentFileBytes) throw std::runtime_error("segment would exceed 4 GiB");
    } catch (...) {
        index_.resize(indexBefore);
        bytesSinceIndex_ = sinceIndexBefore;
        throw;
    }

    commitWrite(std::vector<uint8_t>(data, data + n), indexBuf, indexBefore);
    const size_t count = static_cast<size_t>(offset - next_);
    next_ = offset;
    maxTimestamp_ = maxTs;
    return count;
}

void Segment::truncateTo(uint64_t offset) {
    if (offset >= next_) return;
    if (offset < base_) throw std::invalid_argument("truncateTo below segment base");
    const Range r = locate(offset, next_, 1, true);
    const uint64_t pos = r.position;
    if (::ftruncate(logFd_.get(), static_cast<off_t>(pos)) < 0) throwErrno("ftruncate");
    const auto rel = static_cast<uint32_t>(offset - base_);
    while (!index_.empty() && (index_.back().first >= rel || index_.back().second >= pos)) index_.pop_back();
    if (index_.empty() && pos > 0) index_.emplace_back(0, 0);
    rewriteIndexFile();
    size_ = pos;
    next_ = offset;
    bytesSinceIndex_ = index_.empty() ? 0 : pos - index_.back().second;
}

Segment::Range Segment::locate(uint64_t offset, uint64_t limitOffset, size_t maxBytes, bool mustReturnOne) const {
    Range r;
    r.firstOffset = r.endOffset = offset;
    if (offset < base_ || offset >= next_ || offset >= limitOffset || index_.empty()) return r;

    // Nearest index entry at or before the target offset.
    const auto rel = static_cast<uint32_t>(offset - base_);
    auto it = std::upper_bound(index_.begin(), index_.end(), rel,
                               [](uint32_t v, const std::pair<uint32_t, uint32_t>& e) { return v < e.first; });
    --it;  // safe: the first entry is always relative offset 0
    uint64_t pos = it->second;

    HeaderScanner scan(logFd_.get(), size_);
    RecordHeader h;
    bool started = false;
    while (scan.headerAt(pos, h)) {
        if (h.offset >= limitOffset) break;
        const uint64_t recSize = kRecordHeaderBytes + h.bodyLen;
        if (h.offset >= offset) {
            // Respect maxBytes, except that the first record of a fetch is always returned
            // so a consumer can never get stuck behind one large record.
            const bool firstOfFetch = mustReturnOne && r.length == 0;
            if (r.length + recSize > maxBytes && !firstOfFetch) break;
            if (!started) {
                started = true;
                r.position = pos;
                r.firstOffset = h.offset;
            }
            r.length += recSize;
            r.endOffset = h.offset + 1;
            if (r.length >= maxBytes) break;
        }
        pos += recSize;
    }
    return r;
}

void Segment::readRange(const Range& range, std::vector<uint8_t>& out) const {
    if (range.empty()) return;
    const size_t old = out.size();
    out.resize(old + range.length);
    preadFull(logFd_.get(), out.data() + old, range.length, range.position);
}

void Segment::flush() {
    if (::fdatasync(logFd_.get()) < 0) throwErrno("fdatasync log");
    if (::fdatasync(indexFd_.get()) < 0) throwErrno("fdatasync index");
}

void Segment::removeFiles() {
    std::error_code ec;
    fs::remove(logPath_, ec);
    fs::remove(indexPath_, ec);
}

}  // namespace kestrel
