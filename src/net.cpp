#include "kestrel/net.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/uio.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <system_error>

#include "kestrel/protocol.h"

namespace kestrel::net {
namespace {

[[noreturn]] void throwErrno(const char* what) {
    throw std::system_error(errno, std::generic_category(), what);
}

addrinfo* resolve(const std::string& host, uint16_t port, bool passive) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (passive) hints.ai_flags = AI_PASSIVE;
    addrinfo* res = nullptr;
    const std::string service = std::to_string(port);
    int rc = ::getaddrinfo(host.empty() ? nullptr : host.c_str(), service.c_str(), &hints, &res);
    if (rc != 0) throw std::runtime_error("getaddrinfo(" + host + "): " + gai_strerror(rc));
    return res;
}

}  // namespace

bool readFull(int fd, void* buf, size_t n) {
    auto* p = static_cast<uint8_t*>(buf);
    size_t got = 0;
    while (got < n) {
        ssize_t r = ::recv(fd, p + got, n - got, 0);
        if (r > 0) {
            got += static_cast<size_t>(r);
        } else if (r == 0) {
            if (got == 0) return false;
            throw std::runtime_error("connection closed mid-message");
        } else if (errno != EINTR) {
            throwErrno("recv");
        }
    }
    return true;
}

void writeFull(int fd, const void* buf, size_t n) {
    const auto* p = static_cast<const uint8_t*>(buf);
    size_t sent = 0;
    while (sent < n) {
        ssize_t w = ::send(fd, p + sent, n - sent, MSG_NOSIGNAL);
        if (w >= 0) {
            sent += static_cast<size_t>(w);
        } else if (errno != EINTR) {
            throwErrno("send");
        }
    }
}

bool readFrame(int fd, std::vector<uint8_t>& out) {
    uint8_t hdr[4];
    if (!readFull(fd, hdr, 4)) return false;
    uint32_t len = (uint32_t(hdr[0]) << 24) | (uint32_t(hdr[1]) << 16) | (uint32_t(hdr[2]) << 8) | hdr[3];
    if (len > kMaxFrameBytes) throw std::runtime_error("frame too large: " + std::to_string(len));
    out.resize(len);
    if (len > 0 && !readFull(fd, out.data(), len)) throw std::runtime_error("connection closed mid-frame");
    return true;
}

void writeFrame(int fd, const std::vector<uint8_t>& payload) {
    if (payload.size() > kMaxFrameBytes) throw std::runtime_error("frame too large to send");
    const uint32_t len = static_cast<uint32_t>(payload.size());
    uint8_t hdr[4] = {uint8_t(len >> 24), uint8_t(len >> 16), uint8_t(len >> 8), uint8_t(len)};

    // Header + payload in one syscall (scatter/gather), handling partial writes.
    iovec iov[2] = {{hdr, 4}, {const_cast<uint8_t*>(payload.data()), payload.size()}};
    iovec* cur = iov;
    int count = payload.empty() ? 1 : 2;
    while (count > 0) {
        msghdr msg{};
        msg.msg_iov = cur;
        msg.msg_iovlen = static_cast<size_t>(count);
        ssize_t w = ::sendmsg(fd, &msg, MSG_NOSIGNAL);
        if (w < 0) {
            if (errno == EINTR) continue;
            throwErrno("sendmsg");
        }
        auto left = static_cast<size_t>(w);
        while (count > 0 && left >= cur->iov_len) {
            left -= cur->iov_len;
            ++cur;
            --count;
        }
        if (count > 0) {
            cur->iov_base = static_cast<uint8_t*>(cur->iov_base) + left;
            cur->iov_len -= left;
        }
    }
}

Fd listenTcp(const std::string& host, uint16_t port, int backlog) {
    addrinfo* res = resolve(host, port, true);
    Fd fd(::socket(res->ai_family, res->ai_socktype | SOCK_CLOEXEC, res->ai_protocol));
    if (!fd.valid()) {
        ::freeaddrinfo(res);
        throwErrno("socket");
    }
    int one = 1;
    ::setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    int rc = ::bind(fd.get(), res->ai_addr, res->ai_addrlen);
    ::freeaddrinfo(res);
    if (rc < 0) throwErrno("bind");
    if (::listen(fd.get(), backlog) < 0) throwErrno("listen");
    return fd;
}

Fd connectTcp(const std::string& host, uint16_t port) {
    addrinfo* res = resolve(host, port, false);
    Fd fd(::socket(res->ai_family, res->ai_socktype | SOCK_CLOEXEC, res->ai_protocol));
    if (!fd.valid()) {
        ::freeaddrinfo(res);
        throwErrno("socket");
    }
    int rc;
    do {
        rc = ::connect(fd.get(), res->ai_addr, res->ai_addrlen);
    } while (rc < 0 && errno == EINTR);
    ::freeaddrinfo(res);
    if (rc < 0) throwErrno("connect");
    return fd;
}

uint16_t localPort(int fd) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) < 0) throwErrno("getsockname");
    return ntohs(addr.sin_port);
}

void setNoDelay(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

}  // namespace kestrel::net
