// Clustered mode: automatic leader election, failover, fencing and divergent-tail truncation.

#include <netinet/in.h>
#include <sys/socket.h>

#include <chrono>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <atomic>
#include <map>
#include <mutex>
#include <random>
#include <thread>

#include "kestrel/broker.h"
#include "kestrel/client.h"
#include "kestrel/net.h"
#include "test_framework.h"

using namespace kestrel;
using namespace std::chrono_literals;

namespace {

uint16_t freePort() {
    Fd fd = net::listenTcp("127.0.0.1", 0);
    return net::localPort(fd.get());
}

bool eventually(const std::function<bool()>& pred, int timeoutMs = 8000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(10ms);
    }
    return pred();
}

// N brokers on loopback that know each other as peers.
struct TestCluster {
    std::vector<std::unique_ptr<TempDir>> dirs;
    std::vector<uint16_t> ports;
    std::vector<std::unique_ptr<Broker>> brokers;

    explicit TestCluster(size_t n) {
        for (size_t i = 0; i < n; ++i) {
            dirs.push_back(std::make_unique<TempDir>());
            ports.push_back(freePort());
            brokers.emplace_back();
        }
        for (size_t i = 0; i < n; ++i) start(i);
    }
    ~TestCluster() {
        for (auto& b : brokers)
            if (b) b->stop();
    }

    BrokerConfig config(size_t i) const {
        BrokerConfig cfg;
        cfg.host = "127.0.0.1";
        cfg.port = ports[i];
        cfg.dataDir = dirs[i]->path();
        cfg.brokerId = static_cast<uint32_t>(i + 1);
        cfg.heartbeatMs = 50;
        cfg.electionTimeoutMs = 300;
        cfg.minInsyncReplicas = 2;
        cfg.ackTimeoutMs = 2000;
        cfg.partition.replicaLagMs = 2000;
        for (size_t j = 0; j < ports.size(); ++j) {
            if (j != i) cfg.peers.push_back({static_cast<uint32_t>(j + 1), "127.0.0.1", ports[j]});
        }
        return cfg;
    }
    void start(size_t i) {
        brokers[i] = std::make_unique<Broker>(config(i));
        brokers[i]->start();
    }
    void stop(size_t i) {
        brokers[i]->stop();
        brokers[i].reset();
    }
    // Index of the single leader that every running broker agrees on, or -1.
    int agreedLeader() const {
        int leader = -1;
        uint64_t epoch = 0;
        for (size_t i = 0; i < brokers.size(); ++i) {
            if (!brokers[i]) continue;
            if (brokers[i]->clusterStatus().role == Role::Leader) {
                if (leader != -1) return -1;
                leader = static_cast<int>(i);
                epoch = brokers[i]->clusterStatus().epoch;
            }
        }
        if (leader < 0) return -1;
        for (size_t i = 0; i < brokers.size(); ++i) {
            if (!brokers[i]) continue;
            const ClusterStatus s = brokers[i]->clusterStatus();
            if (s.epoch != epoch || s.leaderId != static_cast<uint32_t>(leader + 1)) return -1;
        }
        return leader;
    }
    int waitForLeader(int timeoutMs = 8000) const {
        int l = -1;
        eventually([&] { return (l = agreedLeader()) >= 0; }, timeoutMs);
        return l;
    }
    std::vector<std::pair<std::string, uint16_t>> endpoints() const {
        std::vector<std::pair<std::string, uint16_t>> out;
        for (uint16_t p : ports) out.emplace_back("127.0.0.1", p);
        return out;
    }
};

std::vector<std::string> valuesOf(Broker& b, const std::string& topic, uint32_t p) {
    std::vector<std::string> out;
    for (const auto& r : b.logs().partition(topic, p).read(0, 64 << 20)) {
        out.emplace_back(r.value.begin(), r.value.end());
    }
    return out;
}

Record rec(const std::string& v) {
    Record r;
    r.value.assign(v.begin(), v.end());
    return r;
}

}  // namespace

TEST(cluster_elects_exactly_one_leader) {
    TestCluster c(3);
    const int leader = c.waitForLeader();
    CHECK(leader >= 0);
    // Writes go to the leader; the others refuse them.
    for (size_t i = 0; i < 3; ++i) {
        Client cl("127.0.0.1", c.ports[i]);
        if (static_cast<int>(i) == leader) {
            cl.createTopic("t", 1);
        } else {
            CHECK_THROWS(cl.produce("t", 0, {rec("x")}), KafkaError);
        }
    }
    CHECK_EQ(c.agreedLeader(), leader);  // stable: no spurious re-elections
}

TEST(cluster_fails_over_without_losing_acknowledged_writes) {
    TestCluster c(3);
    CHECK(c.waitForLeader() >= 0);
    ClusterClient client(c.endpoints(), 2000, 15000);
    client.createTopic("orders", 2);
    std::set<std::string> acked;
    for (int i = 0; i < 300; ++i) {
        client.produce("orders", i % 2, {rec("a" + std::to_string(i))}, kAcksAll);
        acked.insert("a" + std::to_string(i));
    }
    const int old = c.agreedLeader();
    c.stop(static_cast<size_t>(old));

    const auto t0 = std::chrono::steady_clock::now();
    const int next = c.waitForLeader();
    CHECK(next >= 0 && next != old);
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    CHECK(ms < 3000);

    for (int i = 0; i < 300; ++i) {  // the client finds the new leader by itself
        client.produce("orders", i % 2, {rec("b" + std::to_string(i))}, kAcksAll);
        acked.insert("b" + std::to_string(i));
    }
    std::set<std::string> stored;
    for (uint32_t p = 0; p < 2; ++p) {
        for (const auto& v : valuesOf(*c.brokers[next], "orders", p)) stored.insert(v);
    }
    for (const auto& v : acked) CHECK(stored.count(v) == 1);
    CHECK(client.leaderChanges() >= 2);
}

TEST(cluster_returning_leader_truncates_divergent_tail) {
    TestCluster c(3);
    const int l = c.waitForLeader();
    CHECK(l >= 0);
    ClusterClient client(c.endpoints(), 2000, 15000);
    client.createTopic("t", 1);
    for (int i = 0; i < 50; ++i) client.produce("t", 0, {rec("ok" + std::to_string(i))}, kAcksAll);
    // Followers must have everything before they go down.
    std::vector<size_t> followers;
    for (size_t i = 0; i < 3; ++i)
        if (static_cast<int>(i) != l) followers.push_back(i);
    for (size_t f : followers) {
        CHECK(eventually([&] { return c.brokers[f]->logs().partition("t", 0).logEndOffset() == 50; }));
    }
    for (size_t f : followers) c.stop(f);

    // The isolated leader still takes acks=1 writes until check-quorum makes it step down.
    // They are never replicated: a divergent tail.
    Client direct("127.0.0.1", c.ports[l]);
    int divergent = 0;
    for (int i = 0; i < 20; ++i) {
        try {
            direct.produce("t", 0, {rec("lost" + std::to_string(i))}, kAcksLeader);
            ++divergent;
        } catch (const KafkaError&) {
            break;
        }
    }
    CHECK(divergent > 0);
    CHECK(eventually([&] { return c.brokers[l]->clusterStatus().role != Role::Leader; }));  // check-quorum
    c.stop(static_cast<size_t>(l));

    for (size_t f : followers) c.start(f);
    const int nl = c.waitForLeader();
    CHECK(nl >= 0 && nl != l);
    for (int i = 0; i < 30; ++i) client.produce("t", 0, {rec("new" + std::to_string(i))}, kAcksAll);

    c.start(static_cast<size_t>(l));  // comes back as a follower and must drop its tail
    CHECK(eventually([&] { return valuesOf(*c.brokers[l], "t", 0) == valuesOf(*c.brokers[nl], "t", 0); }));
    const auto vals = valuesOf(*c.brokers[l], "t", 0);
    CHECK_EQ(vals.size(), static_cast<size_t>(80));
    for (const auto& v : vals) CHECK(v.rfind("lost", 0) != 0);
}

TEST(cluster_leader_without_quorum_stops_accepting_writes) {
    TestCluster c(3);
    const int l = c.waitForLeader();
    CHECK(l >= 0);
    Client direct("127.0.0.1", c.ports[l]);
    direct.createTopic("t", 1);
    for (size_t i = 0; i < 3; ++i)
        if (static_cast<int>(i) != l) c.stop(i);
    CHECK(eventually([&] { return c.brokers[l]->clusterStatus().role != Role::Leader; }, 3000));
    bool notLeader = false;
    try {
        direct.produce("t", 0, {rec("x")}, kAcksLeader);
    } catch (const KafkaError& e) {
        notLeader = e.code() == ErrorCode::NotLeader;
    }
    CHECK(notLeader);
}

TEST(cluster_epoch_and_vote_survive_restart) {
    TestCluster c(3);
    const int l = c.waitForLeader();
    CHECK(l >= 0);
    const uint64_t epoch = c.brokers[0]->clusterStatus().epoch;
    c.stop(0);
    c.start(0);
    CHECK(c.brokers[0]->clusterStatus().epoch >= epoch);  // persisted, never goes backwards
    CHECK(c.waitForLeader() >= 0);
}

TEST(cluster_survives_repeated_leader_kills) {
    TestCluster c(3);
    CHECK(c.waitForLeader() >= 0);
    ClusterClient client(c.endpoints(), 2000, 15000);
    client.createTopic("t", 1);
    std::set<std::string> acked;
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 40; ++i) {
            const std::string v = "r" + std::to_string(round) + "-" + std::to_string(i);
            client.produce("t", 0, {rec(v)}, kAcksAll);
            acked.insert(v);
        }
        const int l = c.waitForLeader();
        CHECK(l >= 0);
        c.stop(static_cast<size_t>(l));
        CHECK(c.waitForLeader() >= 0);
        c.start(static_cast<size_t>(l));
    }
    const int l = c.waitForLeader();
    std::set<std::string> stored;
    for (const auto& v : valuesOf(*c.brokers[l], "t", 0)) stored.insert(v);
    for (const auto& v : acked) CHECK(stored.count(v) == 1);
    // Every replica converges on the leader's log.
    for (size_t i = 0; i < 3; ++i) {
        CHECK(eventually([&] { return valuesOf(*c.brokers[i], "t", 0) == valuesOf(*c.brokers[l], "t", 0); }));
    }
}

namespace {
// Cuts broker i off from every other broker (both directions); clients can still reach it.
void isolate(TestCluster& c, size_t i) {
    std::set<uint32_t> others;
    for (size_t j = 0; j < c.brokers.size(); ++j) {
        if (j == i) continue;
        others.insert(static_cast<uint32_t>(j + 1));
        c.brokers[j]->setPartitionedFrom({static_cast<uint32_t>(i + 1)});
    }
    c.brokers[i]->setPartitionedFrom(others);
}
void heal(TestCluster& c) {
    for (auto& b : c.brokers)
        if (b) b->setPartitionedFrom({});
}
}  // namespace

TEST(cluster_idempotent_producer_never_duplicates_retries) {
    TestCluster c(3);
    CHECK(c.waitForLeader() >= 0);
    ClusterClient client(c.endpoints(), 2000, 15000);
    client.createTopic("t", 1);
    Client direct("127.0.0.1", c.ports[static_cast<size_t>(c.agreedLeader())]);
    const auto first = direct.produceIdempotent("t", 0, {rec("x")}, kAcksAll, 42, 0);
    const auto again = direct.produceIdempotent("t", 0, {rec("x")}, kAcksAll, 42, 0);  // a retry
    CHECK_EQ(again.baseOffset, first.baseOffset);
    bool outOfOrder = false;
    try {
        direct.produceIdempotent("t", 0, {rec("y")}, kAcksAll, 42, 5);  // skips sequences
    } catch (const KafkaError& e) {
        outOfOrder = e.code() == ErrorCode::OutOfOrderSequence;
    }
    CHECK(outOfOrder);
    direct.produceIdempotent("t", 0, {rec("y")}, kAcksAll, 42, 1);
    // The producer state reaches the followers: after a failover the retry is still recognised.
    const int l = c.agreedLeader();
    for (size_t i = 0; i < 3; ++i) {
        CHECK(eventually([&] { return c.brokers[i]->logs().partition("t", 0).logEndOffset() == 2; }));
    }
    c.stop(static_cast<size_t>(l));
    const int nl = c.waitForLeader();
    CHECK(nl >= 0);
    Client fresh("127.0.0.1", c.ports[static_cast<size_t>(nl)]);
    const auto retried = fresh.produceIdempotent("t", 0, {rec("y")}, kAcksAll, 42, 1);
    CHECK_EQ(retried.baseOffset, static_cast<uint64_t>(1));
    CHECK_EQ(valuesOf(*c.brokers[nl], "t", 0).size(), static_cast<size_t>(2));
}

TEST(cluster_topic_survives_immediate_leader_loss) {
    TestCluster c(3);
    const int l = c.waitForLeader();
    CHECK(l >= 0);
    Client direct("127.0.0.1", c.ports[static_cast<size_t>(l)]);
    direct.createTopic("fresh", 2);  // returns only once followers have it
    c.stop(static_cast<size_t>(l));
    const int nl = c.waitForLeader();
    CHECK(nl >= 0);
    CHECK_EQ(c.brokers[nl]->logs().partitionCount("fresh"), 2u);
}

// Jepsen-style: random network partitions (leader isolated, a follower isolated, healed) while a
// client writes with acks=all. Afterwards every acknowledged write must be present exactly once
// and every replica must hold the same log.
TEST(cluster_survives_random_network_partitions) {
    TestCluster c(3);
    CHECK(c.waitForLeader() >= 0);
    ClusterClient setup(c.endpoints(), 2000, 15000);
    setup.createTopic("jepsen", 2);
    std::atomic<bool> stop{false};
    std::mutex mu;
    std::set<std::string> acked;
    std::thread writer([&] {
        ClusterClient client(c.endpoints(), 1500, 20000);
        for (int i = 0; !stop; ++i) {
            const std::string v = "w" + std::to_string(i);
            try {
                client.produce("jepsen", i % 2, {rec(v)}, kAcksAll);
                std::lock_guard lock(mu);
                acked.insert(v);
            } catch (const std::exception&) {
            }
        }
    });
    std::mt19937 rng(1234);
    for (int round = 0; round < 6; ++round) {
        std::this_thread::sleep_for(std::chrono::milliseconds(600));
        const int l = c.agreedLeader();
        const size_t victim = (round % 2 == 0 && l >= 0) ? static_cast<size_t>(l) : rng() % 3;
        isolate(c, victim);
        std::this_thread::sleep_for(std::chrono::milliseconds(1500));
        heal(c);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1500));
    stop = true;
    writer.join();
    const int l = c.waitForLeader();
    CHECK(l >= 0);
    std::map<std::string, int> count;
    for (uint32_t p = 0; p < 2; ++p) {
        CHECK(eventually([&] {
            for (size_t i = 0; i < 3; ++i)
                if (valuesOf(*c.brokers[i], "jepsen", p) != valuesOf(*c.brokers[l], "jepsen", p)) return false;
            return true;
        }));
        for (const auto& v : valuesOf(*c.brokers[l], "jepsen", p)) ++count[v];
    }
    CHECK(acked.size() > 100);
    for (const auto& v : acked) CHECK_EQ(count[v], 1);  // not lost, not duplicated
}
