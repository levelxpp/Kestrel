// kestrel-failover: measures automatic failover on a 3-broker cluster (loopback, one process).
//
// A producer writes numbered records with acks=all through ClusterClient while the leader is
// killed every few seconds and restarted a second later. Reports, per kill, the time from the
// kill to the next acknowledged write, then checks that every acknowledged record is in the
// final log and that all replicas converged to the same log.
//
//   kestrel-failover [--kills 10] [--interval-ms 2500] [--heartbeat-ms 100] [--election-ms 600]
//                    [--nemesis kill|partition]
//
// --nemesis partition: instead of killing the leader, cut it off from the other brokers for
// 3 s (clients can still reach it), then heal the network.

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <thread>

#include "args.h"
#include "kestrel/broker.h"
#include "kestrel/client.h"
#include "kestrel/net.h"

using namespace kestrel;
using Clock = std::chrono::steady_clock;

int main(int argc, char** argv) {
    Args args(argc, argv);
    const int kills = static_cast<int>(args.getInt("kills", 10));
    const int intervalMs = static_cast<int>(args.getInt("interval-ms", 2500));
    const int64_t hbMs = args.getInt("heartbeat-ms", 100);
    const int64_t electionMs = args.getInt("election-ms", 600);
    const bool partition = args.get("nemesis", "kill") == "partition";
    const size_t n = 3;

    const auto root = std::filesystem::temp_directory_path() / ("kestrel-failover-" + std::to_string(::getpid()));
    std::vector<uint16_t> ports;
    for (size_t i = 0; i < n; ++i) {
        Fd fd = net::listenTcp("127.0.0.1", 0);
        ports.push_back(net::localPort(fd.get()));
    }
    auto config = [&](size_t i) {
        BrokerConfig cfg;
        cfg.host = "127.0.0.1";
        cfg.port = ports[i];
        cfg.dataDir = root / ("b" + std::to_string(i + 1));
        cfg.brokerId = static_cast<uint32_t>(i + 1);
        cfg.heartbeatMs = hbMs;
        cfg.electionTimeoutMs = electionMs;
        cfg.minInsyncReplicas = 2;
        cfg.ackTimeoutMs = 2000;
        cfg.partition.replicaLagMs = 2000;
        for (size_t j = 0; j < n; ++j)
            if (j != i) cfg.peers.push_back({static_cast<uint32_t>(j + 1), "127.0.0.1", ports[j]});
        return cfg;
    };
    std::vector<std::unique_ptr<Broker>> brokers(n);
    for (size_t i = 0; i < n; ++i) {
        brokers[i] = std::make_unique<Broker>(config(i));
        brokers[i]->start();
    }
    auto leaderIndex = [&]() -> int {
        for (size_t i = 0; i < n; ++i)
            if (brokers[i] && brokers[i]->clusterStatus().role == Role::Leader) return static_cast<int>(i);
        return -1;
    };

    std::vector<std::pair<std::string, uint16_t>> eps;
    for (auto p : ports) eps.emplace_back("127.0.0.1", p);
    ClusterClient setup(eps, 2000, 30000);
    setup.createTopic("bench", 3);

    std::atomic<bool> stop{false};
    std::mutex ackMu;
    std::vector<std::pair<Clock::time_point, Clock::time_point>> ackTimes;  // (sent, acked)
    std::set<uint64_t> acked;
    uint64_t failedCalls = 0;
    std::thread producer([&] {
        ClusterClient client(eps, 2000, 30000);
        uint64_t seq = 0;
        while (!stop) {
            Record r;
            const std::string v = std::to_string(seq);
            r.value.assign(v.begin(), v.end());
            try {
                const auto sent = Clock::now();
                client.produce("bench", static_cast<int32_t>(seq % 3), {r}, kAcksAll);
                std::lock_guard lock(ackMu);
                ackTimes.emplace_back(sent, Clock::now());
                acked.insert(seq);
            } catch (const std::exception&) {
                std::lock_guard lock(ackMu);
                ++failedCalls;  // gave up after 30 s: not acknowledged, may or may not be stored
            }
            ++seq;
        }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    std::vector<double> gaps;
    for (int k = 0; k < kills; ++k) {
        std::this_thread::sleep_for(std::chrono::milliseconds(intervalMs));
        const int l = leaderIndex();
        if (l < 0) {
            --k;
            continue;
        }
        const auto killAt = Clock::now();
        if (partition) {
            std::set<uint32_t> others;
            for (size_t j = 0; j < n; ++j) {
                if (j == static_cast<size_t>(l)) continue;
                others.insert(static_cast<uint32_t>(j + 1));
                brokers[j]->setPartitionedFrom({static_cast<uint32_t>(l + 1)});
            }
            brokers[static_cast<size_t>(l)]->setPartitionedFrom(others);
        } else {
            brokers[static_cast<size_t>(l)]->stop();
            brokers[static_cast<size_t>(l)].reset();
        }
        // Wait for the first acknowledged write after the kill.
        Clock::time_point firstAck{};
        while (firstAck == Clock::time_point{}) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
            std::lock_guard lock(ackMu);
            // First write that was *sent* after the kill and acknowledged (an in-flight request
            // that the old leader answered just before dying does not count).
            for (auto it = ackTimes.rbegin(); it != ackTimes.rend() && it->second > killAt; ++it) {
                if (it->first >= killAt) firstAck = it->second;
            }
            if (firstAck != Clock::time_point{}) {
                for (const auto& [s, a] : ackTimes)
                    if (s >= killAt) {
                        firstAck = a;
                        break;
                    }
            }
        }
        const double gap = std::chrono::duration<double, std::milli>(firstAck - killAt).count();
        gaps.push_back(gap);
        std::cout << (partition ? "partition " : "kill ") << (k + 1) << ": broker " << (l + 1)
                  << (partition ? " cut off" : " killed") << ", writes resumed after " << gap << " ms" << std::endl;
        if (partition) {
            std::this_thread::sleep_for(std::chrono::milliseconds(3000) - (Clock::now() - killAt));
            for (auto& b : brokers) b->setPartitionedFrom({});
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            brokers[static_cast<size_t>(l)] = std::make_unique<Broker>(config(static_cast<size_t>(l)));
            brokers[static_cast<size_t>(l)]->start();
        }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    stop = true;
    producer.join();

    // Let every replica catch up, then compare.
    const int l = leaderIndex();
    auto values = [&](size_t b, uint32_t p) {
        std::vector<std::string> out;
        for (const auto& r : brokers[b]->logs().partition("bench", p).read(0, 1u << 30))
            out.emplace_back(r.value.begin(), r.value.end());
        return out;
    };
    bool converged = false;
    for (int t = 0; t < 500 && !converged; ++t) {
        converged = true;
        for (uint32_t p = 0; p < 3; ++p)
            for (size_t b = 0; b < n; ++b) converged = converged && values(b, p) == values(static_cast<size_t>(l), p);
        if (!converged) std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::map<uint64_t, int> count;
    for (uint32_t p = 0; p < 3; ++p)
        for (const auto& v : values(static_cast<size_t>(l), p)) ++count[std::stoull(v)];
    uint64_t lost = 0, dups = 0;
    for (uint64_t s : acked) lost += count.count(s) ? 0 : 1;
    for (const auto& [s, c] : count) dups += c > 1 ? static_cast<uint64_t>(c - 1) : 0;

    std::sort(gaps.begin(), gaps.end());
    auto pct = [&](double q) { return gaps[std::min(gaps.size() - 1, static_cast<size_t>(q * (gaps.size() - 1) + 0.5))]; };
    double sum = 0;
    for (double g : gaps) sum += g;
    std::cout << (partition ? "\nleader partitions:     " : "\nleader kills:          ") << gaps.size() << "\n"
              << "write unavailability:  median " << pct(0.5) << " ms, mean " << sum / gaps.size() << " ms, max "
              << gaps.back() << " ms\n"
              << "acknowledged writes:   " << acked.size() << " (calls that gave up: " << failedCalls << ")\n"
              << "lost acknowledged:     " << lost << "\n"
              << "duplicates (retries):  " << dups << "\n"
              << "replicas converged:    " << (converged ? "yes" : "NO") << "\n";
    for (auto& b : brokers)
        if (b) b->stop();
    std::filesystem::remove_all(root);
    return (lost == 0 && converged) ? 0 : 1;
}
