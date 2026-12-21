// kestrel-bench: produce/consume throughput and latency benchmark against a running broker.
//   kestrel-bench [--messages 1000000] [--size 100] [--batch 100] [--producers 4] [--partitions 4]
//            [--acks 1|all] [--idle-connections 0] [--host 127.0.0.1] [--port 9092]
// --idle-connections N opens N extra client connections (each makes a request) and keeps them
// open for the whole run, to show the epoll broker serving many concurrent clients.
// Each producer thread uses its own connection and writes to its own partition.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "args.h"
#include "kestrel/client.h"

using Clock = std::chrono::steady_clock;

namespace {

double percentile(std::vector<double>& v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    const auto idx = static_cast<size_t>(p / 100.0 * static_cast<double>(v.size() - 1));
    return v[idx];
}

}  // namespace

int main(int argc, char** argv) {
    Args args(argc, argv);
    const std::string host = args.get("host", "127.0.0.1");
    const auto port = static_cast<uint16_t>(args.getInt("port", 9092));
    const auto messages = static_cast<size_t>(args.getInt("messages", 1000000));
    const auto size = static_cast<size_t>(args.getInt("size", 100));
    const auto batch = static_cast<size_t>(args.getInt("batch", 100));
    const auto producers = static_cast<size_t>(args.getInt("producers", 4));
    const auto partitions = static_cast<uint32_t>(args.getInt("partitions", static_cast<long long>(producers)));
    const int16_t acks = args.get("acks", "1") == "all" ? kestrel::kAcksAll : kestrel::kAcksLeader;
    const auto idleConnections = static_cast<size_t>(args.getInt("idle-connections", 0));
    const std::string topic =
        "bench-" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());

    try {
        kestrel::Client admin(host, port);
        admin.createTopic(topic, partitions);

        std::vector<std::unique_ptr<kestrel::Client>> idle;
        if (idleConnections > 0) {
            const auto s0 = Clock::now();
            for (size_t i = 0; i < idleConnections; ++i) {
                idle.push_back(std::make_unique<kestrel::Client>(host, port));
                idle.back()->metadata();  // each connection completes a real request
            }
            std::printf("opened %zu extra connections (each served a request) in %.0f ms\n", idle.size(),
                        std::chrono::duration<double, std::milli>(Clock::now() - s0).count());
        }

        const size_t perProducer = messages / producers;
        std::mutex errMu;
        std::string firstError;
        std::vector<std::vector<double>> latencies(producers);
        std::vector<std::thread> threads;

        // ---- produce ----
        const auto t0 = Clock::now();
        for (size_t i = 0; i < producers; ++i) {
            threads.emplace_back([&, i] {
                try {
                    kestrel::Client c(host, port);
                    std::vector<kestrel::Record> recs(batch, kestrel::Record{"", std::string(size, 'x')});
                    size_t sent = 0;
                    while (sent < perProducer) {
                        const size_t n = std::min(batch, perProducer - sent);
                        recs.resize(n);
                        const auto s = Clock::now();
                        c.produce(topic, static_cast<int32_t>(i % partitions), recs, acks);
                        latencies[i].push_back(std::chrono::duration<double, std::micro>(Clock::now() - s).count());
                        sent += n;
                    }
                } catch (const std::exception& e) {
                    std::lock_guard lock(errMu);
                    if (firstError.empty()) firstError = e.what();
                }
            });
        }
        for (auto& t : threads) t.join();
        threads.clear();
        if (!firstError.empty()) throw std::runtime_error("producer failed: " + firstError);
        const double produceSec = std::chrono::duration<double>(Clock::now() - t0).count();

        std::vector<double> all;
        for (auto& l : latencies) all.insert(all.end(), l.begin(), l.end());
        const size_t produced = perProducer * producers;
        const double payloadMB = static_cast<double>(produced * size) / (1024.0 * 1024.0);

        std::printf("PRODUCE  %zu msgs x %zu B, batch %zu, %zu producers, %u partitions, acks=%s\n", produced, size,
                    batch, producers, partitions, acks == kestrel::kAcksAll ? "all" : "1");
        std::printf("  throughput : %.0f msgs/s  (%.1f MB/s payload)\n", static_cast<double>(produced) / produceSec,
                    payloadMB / produceSec);
        const double p50 = percentile(all, 50), p99 = percentile(all, 99), mx = percentile(all, 100);
        std::printf("  batch latency: p50 %.0f us, p99 %.0f us, max %.0f us\n", p50, p99, mx);

        // ---- consume ----
        std::atomic<size_t> consumed{0};
        const auto t1 = Clock::now();
        for (uint32_t p = 0; p < partitions; ++p) {
            threads.emplace_back([&, p] {
                try {
                    kestrel::Client c(host, port);
                    // Read up to the log end. With replication, records only become visible to
                    // consumers once followers have them (high watermark), so keep polling.
                    const uint64_t target = c.listOffsets(topic, p).logEnd;
                    const auto deadline = Clock::now() + std::chrono::seconds(30);
                    uint64_t off = 0;
                    while (off < target && Clock::now() < deadline) {
                        const auto res = c.fetch(topic, p, off, 1 << 20);
                        if (res.records.empty()) {
                            std::this_thread::sleep_for(std::chrono::milliseconds(1));
                            continue;
                        }
                        consumed += res.records.size();
                        off = res.records.back().offset + 1;
                    }
                } catch (const std::exception& e) {
                    std::lock_guard lock(errMu);
                    if (firstError.empty()) firstError = e.what();
                }
            });
        }
        for (auto& t : threads) t.join();
        const double consumeSec = std::chrono::duration<double>(Clock::now() - t1).count();
        std::printf("CONSUME  %zu msgs in %.2f s\n", consumed.load(), consumeSec);
        std::printf("  throughput : %.0f msgs/s  (%.1f MB/s payload)\n",
                    static_cast<double>(consumed.load()) / consumeSec, payloadMB / consumeSec);
        if (consumed.load() != produced) {
            std::fprintf(stderr, "ERROR: consumed %zu != produced %zu\n", consumed.load(), produced);
            return 1;
        }
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
