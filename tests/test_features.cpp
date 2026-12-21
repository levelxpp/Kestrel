// Tests for the epoll server, zero-copy fetch, retention and replication.

#include <sys/socket.h>

#include <chrono>
#include <functional>
#include <memory>
#include <thread>

#include "kestrel/broker.h"
#include "kestrel/bytes.h"
#include "kestrel/client.h"
#include "kestrel/net.h"
#include "kestrel/record_codec.h"
#include "test_framework.h"

using namespace kestrel;
using namespace std::chrono_literals;

namespace {

BrokerConfig cfgFor(const TempDir& dir) {
    BrokerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;
    cfg.dataDir = dir.path();
    return cfg;
}

BrokerConfig followerCfg(const TempDir& dir, uint16_t leaderPort, uint32_t id = 1) {
    BrokerConfig cfg = cfgFor(dir);
    cfg.brokerId = id;
    cfg.leaderHost = "127.0.0.1";
    cfg.leaderPort = leaderPort;
    return cfg;
}

bool waitUntil(const std::function<bool()>& pred, int timeoutMs = 5000) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(5ms);
    }
    return pred();
}

ErrorCode errorOf(const std::function<void()>& fn) {
    try {
        fn();
    } catch (const KafkaError& e) {
        return e.code();
    }
    return ErrorCode::None;
}

std::vector<StoredRecord> fetchAll(Client& c, const std::string& topic, uint32_t p, uint64_t from = 0) {
    std::vector<StoredRecord> all;
    while (true) {
        auto f = c.fetch(topic, p, from, 256 * 1024);
        if (f.records.empty()) break;
        from = f.records.back().offset + 1;
        all.insert(all.end(), f.records.begin(), f.records.end());
    }
    return all;
}

// Log end offset of a partition on `b`, or 0 if the follower has not created it yet.
uint64_t endOf(Broker& b, const std::string& topic, uint32_t p) {
    try {
        return b.logs().partition(topic, p).logEndOffset();
    } catch (const KafkaError&) {
        return 0;
    }
}

std::vector<uint8_t> produceFrame(uint32_t correlationId, const std::string& topic, const std::string& value) {
    ByteWriter w;
    w.u16(static_cast<uint16_t>(ApiKey::Produce));
    w.u32(correlationId);
    w.str(topic);
    w.i32(0);
    w.u16(static_cast<uint16_t>(kAcksLeader));
    w.u32(1);
    w.bytes("");
    w.bytes(value);
    return w.buffer();
}

}  // namespace

// ------------------------------------------------------------------ epoll server

TEST(epoll_serves_many_concurrent_connections) {
    TempDir dir;
    Broker broker(cfgFor(dir));
    broker.start();
    {
        Client admin("127.0.0.1", broker.port());
        admin.createTopic("t", 1);
    }
    constexpr int kConns = 1000;
    std::vector<std::unique_ptr<Client>> clients;
    for (int i = 0; i < kConns; ++i) {
        clients.push_back(std::make_unique<Client>("127.0.0.1", broker.port()));
        clients.back()->metadata();
    }
    CHECK(waitUntil([&] { return broker.connectionCount() == kConns; }));
    for (int i = 0; i < kConns; ++i) clients[i]->produce("t", 0, {{"", std::to_string(i)}});
    CHECK_EQ(broker.logs().partition("t", 0).logEndOffset(), static_cast<uint64_t>(kConns));
    clients.clear();
    CHECK(waitUntil([&] { return broker.connectionCount() == 0; }));
}

TEST(epoll_pipelined_requests_are_answered_in_order) {
    TempDir dir;
    Broker broker(cfgFor(dir));
    broker.start();
    Client("127.0.0.1", broker.port()).createTopic("pipe", 1);

    Fd sock = net::connectTcp("127.0.0.1", broker.port());
    constexpr uint32_t kRequests = 50;
    for (uint32_t i = 1; i <= kRequests; ++i) {  // send everything before reading anything
        net::writeFrame(sock.get(), produceFrame(i, "pipe", "v" + std::to_string(i)));
    }
    for (uint32_t i = 1; i <= kRequests; ++i) {
        std::vector<uint8_t> resp;
        CHECK(net::readFrame(sock.get(), resp));
        ByteReader r(resp);
        CHECK_EQ(r.u32(), i);  // correlation ids come back in order
        CHECK_EQ(r.u16(), 0);
        r.u32();
        CHECK_EQ(r.u64(), static_cast<uint64_t>(i - 1));  // and so do offsets
    }
}

TEST(epoll_survives_bad_clients) {
    TempDir dir;
    Broker broker(cfgFor(dir));
    broker.start();
    {
        // Half a frame, then disconnect.
        Fd s = net::connectTcp("127.0.0.1", broker.port());
        const uint8_t partial[6] = {0, 0, 0, 50, 0, 2};
        net::writeFull(s.get(), partial, sizeof(partial));
    }
    {
        // A frame header claiming 100 MB: the broker must hang up instead of allocating it.
        Fd s = net::connectTcp("127.0.0.1", broker.port());
        const uint8_t huge[4] = {0x06, 0x00, 0x00, 0x00};
        net::writeFull(s.get(), huge, sizeof(huge));
        uint8_t b;
        CHECK(::recv(s.get(), &b, 1, 0) == 0);  // EOF: connection closed by the broker
    }
    Client c("127.0.0.1", broker.port());  // still healthy
    c.createTopic("ok", 1);
    CHECK_EQ(c.produce("ok", 0, {{"", "fine"}}).baseOffset, 0u);
}

// ------------------------------------------------------------------ zero-copy fetch

TEST(sendfile_fetch_with_slow_reader_delivers_exact_bytes) {
    TempDir dir;
    Broker broker(cfgFor(dir));
    broker.start();
    Client c("127.0.0.1", broker.port());
    c.createTopic("big", 1);
    std::vector<Record> batch;
    for (int i = 0; i < 3500; ++i) batch.push_back({"k" + std::to_string(i), std::string(1000, char('a' + i % 26))});
    c.produce("big", 0, batch);

    // A small receive buffer + a pause before reading forces partial sendfile() writes,
    // exercising the EAGAIN -> EPOLLOUT -> resume path.
    Fd s = net::connectTcp("127.0.0.1", broker.port());
    int small = 64 * 1024;
    ::setsockopt(s.get(), SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
    ByteWriter w;
    w.u16(static_cast<uint16_t>(ApiKey::Fetch));
    w.u32(1);
    w.str("big");
    w.u32(0);
    w.u64(0);
    w.u32(kMaxFetchBytes);
    net::writeFrame(s.get(), w.buffer());
    std::this_thread::sleep_for(200ms);

    std::vector<uint8_t> resp;
    CHECK(net::readFrame(s.get(), resp));
    ByteReader r(resp);
    CHECK_EQ(r.u32(), 1u);
    CHECK_EQ(r.u16(), 0);
    r.u64();
    r.u64();
    const uint32_t n = r.u32();
    CHECK(n > 3 * 1024 * 1024);  // more than 3 MB came through sendfile
    std::vector<StoredRecord> recs;
    decodeRecords(resp.data() + r.position(), n, recs, /*verifyCrc=*/true);
    CHECK_EQ(recs.size(), 3500u);
    CHECK_EQ(recs[3499].key, std::string("k3499"));
    CHECK_EQ(recs[1234].value, std::string(1000, char('a' + 1234 % 26)));
}

// ------------------------------------------------------------------ retention

TEST(retention_by_size_deletes_oldest_segments) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.segmentBytes = 4096;
    Partition p(dir.path(), cfg);
    for (int i = 0; i < 1000; ++i) p.append({{"", "value-" + std::to_string(i)}}, nowMillis());
    const size_t before = p.segmentCount();
    CHECK(before > 5);

    const size_t deleted = p.enforceRetention(8192, -1, nowMillis());
    CHECK(deleted > 0);
    CHECK_EQ(p.segmentCount(), before - deleted);
    CHECK(p.sizeBytes() <= 8192 + 4096 + 100);
    CHECK(p.logStartOffset() > 0);
    CHECK_EQ(p.logEndOffset(), 1000u);
    CHECK_THROWS(p.read(0, 100), KafkaError);  // deleted data is out of range
    const auto recs = p.read(p.logStartOffset(), 1 << 20);
    CHECK_EQ(recs.back().offset, 999u);
    CHECK_EQ(recs.size(), 1000 - p.logStartOffset());
}

TEST(retention_by_time_deletes_only_expired_segments) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.segmentBytes = 2048;
    Partition p(dir.path(), cfg);
    const int64_t now = nowMillis();
    for (int i = 0; i < 200; ++i) p.append({{"", "old-" + std::to_string(i)}}, now - 3600 * 1000);  // 1 h old
    const uint64_t firstNew = p.logEndOffset();
    for (int i = 0; i < 200; ++i) p.append({{"", "new-" + std::to_string(i)}}, now);

    p.enforceRetention(-1, 60 * 1000, now);  // keep 1 minute
    CHECK(p.logStartOffset() > 0);
    CHECK(p.logStartOffset() <= firstNew);  // never deletes a segment holding fresh records
    const auto recs = p.read(firstNew, 1 << 20);
    CHECK_EQ(recs.size(), 200u);
    CHECK_EQ(recs.front().value, std::string("new-0"));
}

TEST(retention_does_not_break_inflight_reads) {
    TempDir dir;
    PartitionConfig cfg;
    cfg.segmentBytes = 1024;
    Partition p(dir.path(), cfg);
    for (int i = 0; i < 300; ++i) p.append({{"", "v" + std::to_string(i)}}, nowMillis());

    FetchSlice s = p.slice(0, 1 << 20, true);  // a fetch is in progress on segment 0...
    p.enforceRetention(0, -1, nowMillis());     // ...while retention deletes it
    CHECK(p.logStartOffset() > 0);
    std::vector<uint8_t> buf;
    s.segment->readRange(s.range, buf);  // file is unlinked but still readable via the open fd
    std::vector<StoredRecord> recs;
    decodeRecords(buf.data(), buf.size(), recs);
    CHECK_EQ(recs.front().value, std::string("v0"));
}

TEST(broker_retention_thread_runs_and_consumers_see_log_start) {
    TempDir dir;
    BrokerConfig cfg = cfgFor(dir);
    cfg.partition.segmentBytes = 4096;
    cfg.retentionBytes = 8192;
    cfg.retentionCheckMs = 20;
    Broker broker(cfg);
    broker.start();
    Client c("127.0.0.1", broker.port());
    c.createTopic("logs", 1);
    for (int i = 0; i < 50; ++i) {
        std::vector<Record> batch(20, Record{"", "line-" + std::to_string(i)});
        c.produce("logs", 0, batch);
    }
    // Wait until retention has settled (size within limit + one active segment), so no
    // further deletion can race with the reads below.
    Partition& part = broker.logs().partition("logs", 0);
    CHECK(waitUntil([&] { return part.sizeBytes() <= 8192 + 4096 + 64; }));
    std::this_thread::sleep_for(100ms);
    const auto o = c.listOffsets("logs", 0);
    CHECK(o.logStart > 0);
    CHECK_EQ(o.logEnd, 1000u);
    CHECK(errorOf([&] { c.fetch("logs", 0, 0); }) == ErrorCode::OffsetOutOfRange);
    CHECK_EQ(fetchAll(c, "logs", 0, o.logStart).size(), 1000 - o.logStart);
}

// ------------------------------------------------------------------ replication

TEST(replication_follower_mirrors_leader_byte_for_byte) {
    TempDir leaderDir, followerDir;
    Broker leader(cfgFor(leaderDir));
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("orders", 2);
    for (int i = 0; i < 300; ++i) lc.produce("orders", i % 2, {{"user-" + std::to_string(i), "order-" + std::to_string(i)}});

    Broker follower(followerCfg(followerDir, leader.port()));
    follower.start();
    lc.createTopic("late", 1);  // created after the follower started
    lc.produce("late", 0, {{"", "x"}});

    CHECK(waitUntil([&] {
        return endOf(follower, "orders", 0) == 150 && endOf(follower, "orders", 1) == 150 &&
               endOf(follower, "late", 0) == 1;
    }));

    Client fc("127.0.0.1", follower.port());
    CHECK(waitUntil([&] { return fc.listOffsets("orders", 1).highWatermark == 150; }));
    for (uint32_t p = 0; p < 2; ++p) {
        const auto a = fetchAll(lc, "orders", p);
        const auto b = fetchAll(fc, "orders", p);  // consumers can read from the follower
        CHECK_EQ(a.size(), b.size());
        for (size_t i = 0; i < a.size(); ++i) {
            CHECK(a[i].offset == b[i].offset && a[i].timestamp == b[i].timestamp && a[i].key == b[i].key &&
                  a[i].value == b[i].value);
        }
    }
    CHECK(errorOf([&] { fc.produce("orders", 0, {{"", "nope"}}); }) == ErrorCode::NotLeader);
    CHECK(errorOf([&] { fc.createTopic("x", 1); }) == ErrorCode::NotLeader);
}

TEST(replication_acks_all_requires_and_waits_for_isr) {
    TempDir leaderDir, followerDir;
    BrokerConfig lcfg = cfgFor(leaderDir);
    lcfg.minInsyncReplicas = 2;
    Broker leader(lcfg);
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("payments", 1);

    // No follower yet: acks=all is refused, acks=1 still works.
    CHECK(errorOf([&] { lc.produce("payments", 0, {{"", "p0"}}, kAcksAll); }) == ErrorCode::NotEnoughReplicas);
    CHECK_EQ(lc.produce("payments", 0, {{"", "p0"}}, kAcksLeader).baseOffset, 0u);

    Broker follower(followerCfg(followerDir, leader.port()));
    follower.start();
    Partition& lp = leader.logs().partition("payments", 0);
    CHECK(waitUntil([&] { return lp.inSyncReplicaCount(nowMillis()) == 2; }));

    for (int i = 1; i <= 20; ++i) {
        const auto res = lc.produce("payments", 0, {{"", "p" + std::to_string(i)}}, kAcksAll);
        // acks=all returned => the follower already has this record.
        CHECK(endOf(follower, "payments", 0) >= res.baseOffset + 1);
    }
}

TEST(replication_high_watermark_hides_uncommitted_and_isr_shrinks) {
    TempDir leaderDir, followerDir;
    BrokerConfig lcfg = cfgFor(leaderDir);
    lcfg.partition.replicaLagMs = 1500;  // must exceed the follower's long-poll time (500 ms)
    lcfg.minInsyncReplicas = 2;
    lcfg.ackTimeoutMs = 200;
    Broker leader(lcfg);
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("t", 1);
    Partition& lp = leader.logs().partition("t", 0);

    auto follower = std::make_unique<Broker>(followerCfg(followerDir, leader.port()));
    follower->start();
    CHECK(waitUntil([&] { return lp.inSyncReplicaCount(nowMillis()) == 2; }));
    lc.produce("t", 0, {{"", "a"}}, kAcksAll);
    follower->stop();  // follower dies
    follower.reset();

    // Written to the leader but not yet replicated: consumers must not see it.
    lc.produce("t", 0, {{"", "b"}}, kAcksLeader);
    CHECK_EQ(lc.fetch("t", 0, 0).records.size(), 1u);
    CHECK(errorOf([&] { lc.produce("t", 0, {{"", "c"}}, kAcksAll); }) == ErrorCode::RequestTimedOut);

    // After replicaLagMs the follower drops out of the ISR, the HW moves on and the
    // record becomes visible; acks=all is now refused because the ISR is too small.
    CHECK(waitUntil([&] { return lp.inSyncReplicaCount(nowMillis()) == 1; }));
    CHECK(waitUntil([&] { return lc.fetch("t", 0, 0).records.size() == 3; }));
    CHECK(errorOf([&] { lc.produce("t", 0, {{"", "d"}}, kAcksAll); }) == ErrorCode::NotEnoughReplicas);
}

TEST(replication_follower_restart_resumes_and_resets_after_retention) {
    TempDir leaderDir, followerDir;
    BrokerConfig lcfg = cfgFor(leaderDir);
    lcfg.partition.segmentBytes = 2048;
    lcfg.partition.replicaLagMs = 1000;
    Broker leader(lcfg);
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("events", 1);
    for (int i = 0; i < 100; ++i) lc.produce("events", 0, {{"", "e" + std::to_string(i)}});

    {
        Broker follower(followerCfg(followerDir, leader.port()));
        follower.start();
        CHECK(waitUntil([&] { return endOf(follower, "events", 0) == 100; }));
    }  // follower stops

    for (int i = 100; i < 400; ++i) lc.produce("events", 0, {{"", "e" + std::to_string(i)}});
    Partition& lp = leader.logs().partition("events", 0);
    // Retention never deletes uncommitted data, so first let the dead follower leave the ISR.
    CHECK(waitUntil([&] { return lp.inSyncReplicaCount(nowMillis()) == 1; }));
    lp.enforceRetention(4096, -1, nowMillis());  // leader deletes data the follower never saw
    CHECK(lp.logStartOffset() > 100);

    Broker follower(followerCfg(followerDir, leader.port()));  // restart: its log ends at 100
    follower.start();
    CHECK(waitUntil([&] { return endOf(follower, "events", 0) == 400; }));
    Partition& fp = follower.logs().partition("events", 0);
    CHECK_EQ(fp.logStartOffset(), lp.logStartOffset());  // reset to the leader's log start
    const auto recs = fp.read(fp.logStartOffset(), 1 << 20);
    CHECK_EQ(recs.back().value, std::string("e399"));
}

TEST(replication_new_topic_starts_with_follower_in_isr) {
    TempDir leaderDir, followerDir;
    BrokerConfig lcfg = cfgFor(leaderDir);
    lcfg.minInsyncReplicas = 2;
    Broker leader(lcfg);
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("first", 1);
    Broker follower(followerCfg(followerDir, leader.port()));
    follower.start();
    CHECK(waitUntil([&] { return leader.logs().partition("first", 0).inSyncReplicaCount(nowMillis()) == 2; }));

    // A topic created later must not let acks=all succeed on the leader alone.
    lc.createTopic("fresh", 1);
    const auto res = lc.produce("fresh", 0, {{"", "must-be-replicated"}}, kAcksAll);
    CHECK_EQ(res.baseOffset, 0u);
    CHECK(endOf(follower, "fresh", 0) >= 1);  // acknowledged => already on the follower
}

TEST(replication_follower_registers_before_any_topic_exists) {
    TempDir leaderDir, followerDir;
    BrokerConfig lcfg = cfgFor(leaderDir);
    lcfg.minInsyncReplicas = 2;
    Broker leader(lcfg);
    leader.start();
    Broker follower(followerCfg(followerDir, leader.port()));  // empty cluster: no topics at all
    follower.start();
    std::this_thread::sleep_for(200ms);  // the follower's first (empty) long-poll reaches the leader

    Client lc("127.0.0.1", leader.port());
    lc.createTopic("brand-new", 1);
    CHECK_EQ(lc.produce("brand-new", 0, {{"", "x"}}, kAcksAll).baseOffset, 0u);
    CHECK(endOf(follower, "brand-new", 0) >= 1);
}

TEST(replication_follower_consumers_see_new_data_promptly) {
    TempDir leaderDir, followerDir;
    Broker leader(cfgFor(leaderDir));
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("feed", 1);
    Broker follower(followerCfg(followerDir, leader.port()));
    follower.start();
    CHECK(waitUntil([&] { return leader.logs().partition("feed", 0).inSyncReplicaCount(nowMillis()) == 2; }));

    Client fc("127.0.0.1", follower.port());
    for (int i = 0; i < 5; ++i) {
        lc.produce("feed", 0, {{"", "item-" + std::to_string(i)}}, kAcksAll);
        const auto start = std::chrono::steady_clock::now();
        // Must be visible on the follower well before a 500 ms long-poll would expire.
        CHECK(waitUntil([&] { return fc.fetch("feed", 0, 0).records.size() == static_cast<size_t>(i + 1); }, 200));
        CHECK(std::chrono::steady_clock::now() - start < 200ms);
    }
}

TEST(replication_idle_cluster_does_not_spin) {
    TempDir leaderDir, followerDir;
    Broker leader(cfgFor(leaderDir));
    leader.start();
    Client lc("127.0.0.1", leader.port());
    lc.createTopic("quiet", 3);
    lc.produce("quiet", 0, {{"", "one"}});
    Broker follower(followerCfg(followerDir, leader.port()));
    follower.start();
    CHECK(waitUntil([&] { return endOf(follower, "quiet", 0) == 1; }));
    std::this_thread::sleep_for(300ms);  // let the HW settle on both sides

    const uint64_t before = leader.requestCount();
    std::this_thread::sleep_for(1500ms);
    const uint64_t during = leader.requestCount() - before;
    // Idle long-polls of 500 ms plus a metadata refresh per second: a handful, not thousands.
    CHECK(during < 20);
}
