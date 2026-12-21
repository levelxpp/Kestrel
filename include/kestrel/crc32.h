#pragma once
#include <cstddef>
#include <cstdint>

namespace kestrel {

// Standard CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320).
// Pass a previous result as `crc` to continue a running checksum.
uint32_t crc32(const void* data, size_t n, uint32_t crc = 0);

}  // namespace kestrel
