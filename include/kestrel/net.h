#pragma once
// Thin blocking TCP helpers with length-prefixed framing.

#include <cstdint>
#include <string>
#include <vector>

#include "kestrel/fd.h"

namespace kestrel::net {

// Reads exactly n bytes. Returns false on a clean EOF before the first byte;
// throws std::system_error / std::runtime_error on errors or a truncated read.
bool readFull(int fd, void* buf, size_t n);
void writeFull(int fd, const void* buf, size_t n);

// Frame = [u32 big-endian length][payload]. readFrame returns false on clean EOF.
bool readFrame(int fd, std::vector<uint8_t>& out);
void writeFrame(int fd, const std::vector<uint8_t>& payload);

Fd listenTcp(const std::string& host, uint16_t port, int backlog = 128);
Fd connectTcp(const std::string& host, uint16_t port);
uint16_t localPort(int fd);
void setNoDelay(int fd);

}  // namespace kestrel::net
