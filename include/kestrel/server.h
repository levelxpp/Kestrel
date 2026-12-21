#pragma once
// Non-blocking TCP server: one epoll I/O thread + a worker thread pool.
//
//   I/O thread : accepts connections, reads bytes, splits them into frames, writes responses
//                (including zero-copy sendfile() of segment data). It never touches the disk
//                for request handling, so a slow disk cannot stall other connections.
//   Workers    : run the request handler (storage reads/writes, acks=all waits).
//
// Ordering: each connection has at most one request in flight, so responses always come
// back in request order. While a request is in flight and another complete request is
// already buffered, the connection stops reading (EPOLLIN off) - that is the backpressure.

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "kestrel/fd.h"
#include "kestrel/segment.h"

namespace kestrel {

// A response is a sequence of chunks sent back to back. A chunk is either in-memory bytes or a
// byte range of a segment file, which is sent with sendfile() without ever being copied into
// user space. The first chunk starts with the 4-byte frame length.
struct Response {
    struct Chunk {
        std::vector<uint8_t> bytes;
        std::shared_ptr<Segment> file;  // keeps the file open even if retention deletes it
        uint64_t filePos = 0;
        uint64_t fileLen = 0;
        uint64_t size() const { return file ? fileLen : bytes.size(); }
    };
    std::vector<Chunk> chunks;

    void addBytes(const std::vector<uint8_t>& b) {
        if (b.empty()) return;
        if (!chunks.empty() && !chunks.back().file) {
            chunks.back().bytes.insert(chunks.back().bytes.end(), b.begin(), b.end());
        } else {
            chunks.push_back(Chunk{b, nullptr, 0, 0});
        }
    }
    void addFile(std::shared_ptr<Segment> seg, uint64_t pos, uint64_t len) {
        if (len > 0) chunks.push_back(Chunk{{}, std::move(seg), pos, len});
    }
    uint64_t size() const {
        uint64_t n = 0;
        for (const auto& c : chunks) n += c.size();
        return n;
    }
};

class Server {
public:
    using Handler = std::function<Response(std::vector<uint8_t>&& requestPayload)>;

    Server(Fd listenFd, size_t workerThreads, Handler handler);
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    void start();
    void stop();  // stops accepting, closes connections, waits for in-flight requests
    size_t connectionCount() const { return connCount_.load(); }

private:
    struct Conn;
    struct Completion {
        uint64_t connId;
        Response response;
    };

    void ioLoop();
    void acceptAll();
    void onReadable(Conn& c);
    void tryDispatch(Conn& c);
    void flushOutput(Conn& c);
    void updateInterest(Conn& c);
    void closeConn(uint64_t id);
    void drainCompletions();
    bool hasCompleteFrame(const Conn& c) const;
    void workerLoop();
    void wake();

    Fd listenFd_;
    Fd epollFd_;
    Fd wakeFd_;  // eventfd: workers poke the I/O thread when a response is ready
    Handler handler_;
    size_t workerCount_;

    std::thread ioThread_;
    std::atomic<bool> stopping_{false};
    std::atomic<size_t> connCount_{0};
    uint64_t nextConnId_ = 2;  // 0 = listen socket, 1 = wake fd
    std::unordered_map<uint64_t, std::unique_ptr<Conn>> conns_;  // I/O thread only

    // worker pool
    std::vector<std::thread> workers_;
    std::mutex taskMu_;
    std::condition_variable taskCv_;
    std::deque<std::pair<uint64_t, std::vector<uint8_t>>> tasks_;
    bool workersStopping_ = false;

    // completed responses waiting for the I/O thread
    std::mutex doneMu_;
    std::vector<Completion> done_;
};

}  // namespace kestrel
