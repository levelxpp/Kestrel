#include "kestrel/server.h"

#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <iostream>
#include <system_error>

#include "kestrel/net.h"
#include "kestrel/protocol.h"

namespace kestrel {
namespace {

constexpr uint64_t kListenTag = 0;
constexpr uint64_t kWakeTag = 1;
constexpr size_t kReadChunk = 64 * 1024;

[[noreturn]] void throwErrno(const char* what) {
    throw std::system_error(errno, std::generic_category(), what);
}

void setNonBlocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) throwErrno("fcntl O_NONBLOCK");
}

uint32_t readBE32(const uint8_t* p) {
    return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | p[3];
}

}  // namespace

struct Server::Conn {
    uint64_t id = 0;
    Fd fd;
    std::vector<uint8_t> in;  // unconsumed input starts at inStart
    size_t inStart = 0;
    std::deque<Response> out;
    size_t chunk = 0;         // current chunk of out.front()
    uint64_t chunkSent = 0;   // bytes of that chunk already written
    bool busy = false;        // a request is being handled by a worker
    bool readClosed = false;  // peer closed its write side
    bool wantWrite = false;   // socket buffer was full, waiting for EPOLLOUT
    uint32_t events = 0;      // currently registered epoll events
};

Server::Server(Fd listenFd, size_t workerThreads, Handler handler)
    : listenFd_(std::move(listenFd)), handler_(std::move(handler)), workerCount_(std::max<size_t>(1, workerThreads)) {}

Server::~Server() { stop(); }

void Server::start() {
    setNonBlocking(listenFd_.get());
    epollFd_.reset(::epoll_create1(EPOLL_CLOEXEC));
    if (!epollFd_.valid()) throwErrno("epoll_create1");
    wakeFd_.reset(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!wakeFd_.valid()) throwErrno("eventfd");

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.u64 = kListenTag;
    if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_ADD, listenFd_.get(), &ev) < 0) throwErrno("epoll_ctl listen");
    ev.data.u64 = kWakeTag;
    if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_ADD, wakeFd_.get(), &ev) < 0) throwErrno("epoll_ctl wake");

    for (size_t i = 0; i < workerCount_; ++i) workers_.emplace_back([this] { workerLoop(); });
    ioThread_ = std::thread([this] { ioLoop(); });
}

void Server::wake() {
    const uint64_t one = 1;
    ssize_t rc = ::write(wakeFd_.get(), &one, sizeof(one));
    (void)rc;  // EAGAIN means the counter is already non-zero: the loop will wake anyway
}

void Server::stop() {
    if (stopping_.exchange(true)) return;
    if (ioThread_.joinable()) {
        wake();
        ioThread_.join();
    }
    {
        std::lock_guard lock(taskMu_);
        workersStopping_ = true;
    }
    taskCv_.notify_all();
    for (auto& t : workers_) {
        if (t.joinable()) t.join();
    }
    workers_.clear();
}

// ------------------------------------------------------------------ worker pool

void Server::workerLoop() {
    while (true) {
        std::pair<uint64_t, std::vector<uint8_t>> task;
        {
            std::unique_lock lock(taskMu_);
            taskCv_.wait(lock, [this] { return workersStopping_ || !tasks_.empty(); });
            if (tasks_.empty()) return;  // stopping and nothing left to do
            task = std::move(tasks_.front());
            tasks_.pop_front();
        }
        Response resp = handler_(std::move(task.second));
        {
            std::lock_guard lock(doneMu_);
            done_.push_back({task.first, std::move(resp)});
        }
        wake();
    }
}

// ------------------------------------------------------------------ I/O thread

void Server::ioLoop() {
    std::vector<epoll_event> events(256);
    while (!stopping_) {
        const int n = ::epoll_wait(epollFd_.get(), events.data(), static_cast<int>(events.size()), -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            std::cerr << "epoll_wait failed: " << std::system_category().message(errno) << "\n";
            break;
        }
        for (int i = 0; i < n && !stopping_; ++i) {
            const uint64_t tag = events[i].data.u64;
            const uint32_t ev = events[i].events;
            if (tag == kListenTag) {
                acceptAll();
            } else if (tag == kWakeTag) {
                uint64_t counter;
                while (::read(wakeFd_.get(), &counter, sizeof(counter)) > 0) {
                }
                drainCompletions();
            } else {
                auto it = conns_.find(tag);
                if (it == conns_.end()) continue;  // closed earlier in this batch
                Conn& c = *it->second;
                if (ev & (EPOLLHUP | EPOLLERR)) {  // both directions gone: nothing can be delivered
                    closeConn(tag);
                    continue;
                }
                if (ev & (EPOLLIN | EPOLLRDHUP)) onReadable(c);
                if (!conns_.count(tag)) continue;
                if (ev & EPOLLOUT) {
                    flushOutput(c);
                    if (!conns_.count(tag)) continue;
                    updateInterest(c);
                }
            }
        }
    }
    // Shutting down: close every connection (in-flight completions are simply dropped).
    conns_.clear();
    connCount_ = 0;
}

void Server::acceptAll() {
    while (true) {
        const int fd = ::accept4(listenFd_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                std::cerr << "accept failed: " << std::system_category().message(errno) << "\n";
            }
            return;  // EAGAIN: no more pending connections (or EMFILE: try again next event)
        }
        net::setNoDelay(fd);
        auto c = std::make_unique<Conn>();
        c->id = nextConnId_++;
        c->fd.reset(fd);
        c->events = EPOLLIN | EPOLLRDHUP;
        epoll_event ev{};
        ev.events = c->events;
        ev.data.u64 = c->id;
        if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_ADD, fd, &ev) < 0) continue;  // Fd closes it
        conns_.emplace(c->id, std::move(c));
        ++connCount_;
    }
}

bool Server::hasCompleteFrame(const Conn& c) const {
    const size_t avail = c.in.size() - c.inStart;
    if (avail < 4) return false;
    return avail - 4 >= readBE32(c.in.data() + c.inStart);
}

void Server::onReadable(Conn& c) {
    const uint64_t id = c.id;
    while (!c.readClosed) {
        // Don't buffer more once a full request is waiting behind the in-flight one.
        if (c.busy && hasCompleteFrame(c)) break;
        const size_t old = c.in.size();
        c.in.resize(old + kReadChunk);
        const ssize_t r = ::recv(c.fd.get(), c.in.data() + old, kReadChunk, 0);
        if (r > 0) {
            c.in.resize(old + static_cast<size_t>(r));
            continue;
        }
        c.in.resize(old);
        if (r == 0) {
            c.readClosed = true;
        } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        } else if (errno != EINTR) {
            closeConn(id);  // connection reset etc.
            return;
        }
    }
    tryDispatch(c);
    if (!conns_.count(id)) return;
    if (c.readClosed && !c.busy && c.out.empty()) {
        closeConn(id);
        return;
    }
    updateInterest(c);
}

void Server::tryDispatch(Conn& c) {
    if (c.busy) return;
    const size_t avail = c.in.size() - c.inStart;
    if (avail < 4) return;
    const uint32_t len = readBE32(c.in.data() + c.inStart);
    if (len > kMaxFrameBytes) {
        closeConn(c.id);  // protocol violation: never allocate attacker-chosen sizes
        return;
    }
    if (avail - 4 < len) return;  // frame not complete yet

    const auto begin = c.in.begin() + static_cast<std::ptrdiff_t>(c.inStart + 4);
    std::vector<uint8_t> payload(begin, begin + len);
    c.inStart += 4 + len;
    if (c.inStart == c.in.size()) {
        c.in.clear();
        c.inStart = 0;
    } else if (c.inStart > c.in.size() / 2) {  // compact occasionally
        c.in.erase(c.in.begin(), c.in.begin() + static_cast<std::ptrdiff_t>(c.inStart));
        c.inStart = 0;
    }

    c.busy = true;
    {
        std::lock_guard lock(taskMu_);
        tasks_.emplace_back(c.id, std::move(payload));
    }
    taskCv_.notify_one();
}

void Server::drainCompletions() {
    std::vector<Completion> batch;
    {
        std::lock_guard lock(doneMu_);
        batch.swap(done_);
    }
    for (auto& d : batch) {
        auto it = conns_.find(d.connId);
        if (it == conns_.end()) continue;  // client went away while we were working
        Conn& c = *it->second;
        c.busy = false;
        c.out.push_back(std::move(d.response));
        flushOutput(c);
        if (!conns_.count(d.connId)) continue;
        tryDispatch(c);  // next pipelined request, if any
        if (!conns_.count(d.connId)) continue;
        if (c.readClosed && !c.busy && c.out.empty()) {
            closeConn(d.connId);
            continue;
        }
        if (!c.readClosed) onReadable(c);  // reading may have been paused for backpressure
        else updateInterest(c);
    }
}

void Server::flushOutput(Conn& c) {
    while (!c.out.empty()) {
        Response& r = c.out.front();
        if (c.chunk >= r.chunks.size()) {
            c.out.pop_front();
            c.chunk = 0;
            c.chunkSent = 0;
            continue;
        }
        const Response::Chunk& ch = r.chunks[c.chunk];
        const bool moreFollows = c.chunk + 1 < r.chunks.size();
        ssize_t w;
        if (!ch.file) {
            // MSG_MORE: more chunks follow, let the kernel coalesce them into fewer packets.
            const int flags = MSG_NOSIGNAL | (moreFollows ? MSG_MORE : 0);
            w = ::send(c.fd.get(), ch.bytes.data() + c.chunkSent, ch.bytes.size() - c.chunkSent, flags);
        } else {
            // Zero-copy: page cache -> socket, the data never enters user space.
            off_t off = static_cast<off_t>(ch.filePos + c.chunkSent);
            const size_t len = static_cast<size_t>(std::min<uint64_t>(ch.fileLen - c.chunkSent, 1u << 30));
            w = ::sendfile(c.fd.get(), ch.file->logFd(), &off, len);
            if (w == 0) {  // file shorter than promised: the frame would be corrupt
                closeConn(c.id);
                return;
            }
        }
        if (w < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                c.wantWrite = true;
                return;
            }
            closeConn(c.id);
            return;
        }
        c.chunkSent += static_cast<uint64_t>(w);
        if (c.chunkSent == ch.size()) {
            ++c.chunk;
            c.chunkSent = 0;
        }
    }
    c.wantWrite = false;
}

void Server::updateInterest(Conn& c) {
    // After a half-close stop watching input entirely, otherwise the level-triggered
    // RDHUP event would fire in a loop while the last request is still being handled.
    uint32_t want = 0;
    const bool pauseRead = c.readClosed || (c.busy && hasCompleteFrame(c));
    if (!pauseRead) want |= EPOLLIN | EPOLLRDHUP;
    if (c.wantWrite) want |= EPOLLOUT;
    if (want == c.events) return;
    epoll_event ev{};
    ev.events = want;
    ev.data.u64 = c.id;
    if (::epoll_ctl(epollFd_.get(), EPOLL_CTL_MOD, c.fd.get(), &ev) == 0) c.events = want;
}

void Server::closeConn(uint64_t id) {
    auto it = conns_.find(id);
    if (it == conns_.end()) return;
    ::epoll_ctl(epollFd_.get(), EPOLL_CTL_DEL, it->second->fd.get(), nullptr);
    conns_.erase(it);  // Fd destructor closes the socket
    --connCount_;
}

}  // namespace kestrel
