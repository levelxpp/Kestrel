#pragma once
// Big-endian binary encoding helpers used by the wire protocol and the on-disk format.

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace kestrel {

struct DecodeError : std::runtime_error {
    using std::runtime_error::runtime_error;
};

class ByteWriter {
public:
    void u8(uint8_t v) { buf_.push_back(v); }
    void u16(uint16_t v) { putBE(v, 2); }
    void u32(uint32_t v) { putBE(v, 4); }
    void u64(uint64_t v) { putBE(v, 8); }
    void i32(int32_t v) { u32(static_cast<uint32_t>(v)); }
    void i64(int64_t v) { u64(static_cast<uint64_t>(v)); }

    void raw(const void* p, size_t n) {
        const auto* b = static_cast<const uint8_t*>(p);
        buf_.insert(buf_.end(), b, b + n);
    }
    // Short string: u16 length prefix.
    void str(std::string_view s) {
        if (s.size() > 0xFFFF) throw std::length_error("string longer than 65535 bytes");
        u16(static_cast<uint16_t>(s.size()));
        raw(s.data(), s.size());
    }
    // Arbitrary binary blob: u32 length prefix.
    void bytes(std::string_view s) {
        if (s.size() > 0xFFFFFFFFull) throw std::length_error("blob too large");
        u32(static_cast<uint32_t>(s.size()));
        raw(s.data(), s.size());
    }

    void patchU32(size_t pos, uint32_t v) {
        for (int i = 0; i < 4; ++i) buf_[pos + i] = static_cast<uint8_t>(v >> (8 * (3 - i)));
    }

    void reserve(size_t n) { buf_.reserve(n); }
    size_t size() const { return buf_.size(); }
    std::vector<uint8_t>& buffer() { return buf_; }
    const std::vector<uint8_t>& buffer() const { return buf_; }

private:
    void putBE(uint64_t v, int n) {
        for (int i = n - 1; i >= 0; --i) buf_.push_back(static_cast<uint8_t>(v >> (8 * i)));
    }
    std::vector<uint8_t> buf_;
};

class ByteReader {
public:
    ByteReader(const uint8_t* data, size_t n) : d_(data), n_(n) {}
    explicit ByteReader(const std::vector<uint8_t>& v) : ByteReader(v.data(), v.size()) {}

    uint8_t u8() { need(1); return d_[p_++]; }
    uint16_t u16() { return static_cast<uint16_t>(getBE(2)); }
    uint32_t u32() { return static_cast<uint32_t>(getBE(4)); }
    uint64_t u64() { return getBE(8); }
    int32_t i32() { return static_cast<int32_t>(u32()); }
    int64_t i64() { return static_cast<int64_t>(u64()); }

    std::string str() { return take(u16()); }
    std::string bytes() { return take(u32()); }

    void skip(size_t n) { need(n); p_ += n; }
    size_t remaining() const { return n_ - p_; }
    size_t position() const { return p_; }

private:
    void need(size_t k) const {
        if (n_ - p_ < k) throw DecodeError("unexpected end of buffer");
    }
    uint64_t getBE(int n) {
        need(static_cast<size_t>(n));
        uint64_t v = 0;
        for (int i = 0; i < n; ++i) v = (v << 8) | d_[p_ + i];
        p_ += static_cast<size_t>(n);
        return v;
    }
    std::string take(size_t n) {
        need(n);
        std::string s(reinterpret_cast<const char*>(d_ + p_), n);
        p_ += n;
        return s;
    }

    const uint8_t* d_;
    size_t n_;
    size_t p_ = 0;
};

}  // namespace kestrel
