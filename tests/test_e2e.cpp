// End-to-end tests: real broker on a random port, real TCP clients.

#include <functional>
#include <map>
#include <thread>

#include "kestrel/broker.h"
#include "kestrel/bytes.h"
#include "kestrel/client.h"
#include "test_framework.h"

using namespace kestrel;

namespace {

BrokerConfig testConfig(const TempDir& dir) {
    BrokerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 0;  // any free port
    cfg.dataDir = dir.path();
    return cfg;
}

ErrorCode errorOf(const std::function<void()>& fn) {
    try {
        fn();
    } catch (const KafkaError& e) {
        return e.code();
    }
    return ErrorCode::None;
}

}  // namespace

TEST(e2e_produce_fetch_and_offsets) {
    TempDir dir;
    Broker broker(testConfig(dir));
    broker.start();
    Client c("127.0.0.1", broker.port());

    c.createTopic("orders", 2);
    CHECK(errorOf([&] { c.createTopic("orders", 2); }) == ErrorCode::TopicExists);
    CHECK(errorOf([&] { c.createTopic("bad name", 1); }) == ErrorCode::InvalidName);

    auto res = c.produce("orders", 1, {{"user-1", "order #1"}, {"user-2", "order #2"}, {"", "order #3"}});
    CHECK_EQ(res.partition, 1u);
    CHECK_EQ(res.baseOffset, 0u);

    auto f = c.fetch("orders", 1, 0);
    CHECK_EQ(f.highWatermark, 3u);
    CHECK_EQ(f.records.size(), 3u);
    CHECK_EQ(f.records[0].key, std::string("user-1"));
    CHECK_EQ(f.records[2].value, std::string("order #3"));
    CHECK(f.records[0].timestamp > 0);

    CHECK(!c.fetchOffset("billing", "orders", 1).has_value());
    c.commitOffset("billing", "orders", 1, 2);
    CHECK_EQ(*c.fetchOffset("billing", "orders", 1), 2u);

    auto meta = c.metadata();
    CHECK_EQ(meta.size(), 1u);
    CHECK_EQ(meta[0].first, std::string("orders"));
    CHECK_EQ(meta[0].second, 2u);

    CHECK(errorOf([&] { c.produce("nope", 0, {{"", "x"}}); }) == ErrorCode::UnknownTopic);
    CHECK(errorOf([&] { c.produce("orders", 5, {{"", "x"}}); }) == ErrorCode::UnknownPartition);
    CHECK(errorOf([&] { c.fetch("orders", 1, 99); }) == ErrorCode::OffsetOutOfRange);
    CHECK(errorOf([&] { c.produce("orders", 0, {{"", std::string(kMaxRecordBytes + 1, 'x')}}); }) ==
          ErrorCode::RecordTooLarge);

    // After all those errors the connection is still usable.
    CHECK_EQ(c.produce("orders", 1, {{"", "order #4"}}).baseOffset, 3u);
    broker.stop();
}

TEST(e2e_same_key_goes_to_same_partition) {
    TempDir dir;
    Broker broker(testConfig(dir));
    broker.start();
    Client c("127.0.0.1", broker.port());
    c.createTopic("events", 8);
    const auto p1 = c.produce("events", -1, {{"user-42", "a"}}).partition;
    for (int i = 0; i < 20; ++i) CHECK_EQ(c.produce("events", -1, {{"user-42", "b"}}).partition, p1);

    // Empty key: round-robin should touch several partitions.
    std::map<uint32_t, int> seen;
    for (int i = 0; i < 16; ++i) seen[c.produce("events", -1, {{"", "x"}}).partition]++;
    CHECK(seen.size() > 1);
}

TEST(e2e_concurrent_producers_get_unique_ordered_offsets) {
    TempDir dir;
    Broker broker(testConfig(dir));
    broker.start();
    {
        Client admin("127.0.0.1", broker.port());
        admin.createTopic("load", 1);
    }

    constexpr int kProducers = 8, kBatches = 125, kBatchSize = 8;  // 8000 messages
    std::vector<std::thread> threads;
    for (int t = 0; t < kProducers; ++t) {
        threads.emplace_back([&, t] {
            Client c("127.0.0.1", broker.port());
            int seq = 0;
            for (int b = 0; b < kBatches; ++b) {
                std::vector<Record> batch;
                for (int i = 0; i < kBatchSize; ++i) batch.push_back({std::to_string(t), std::to_string(seq++)});
                c.produce("load", 0, batch);
            }
        });
    }
    for (auto& th : threads) th.join();

    Client c("127.0.0.1", broker.port());
    std::vector<StoredRecord> all;
    uint64_t off = 0;
    while (true) {
        auto f = c.fetch("load", 0, off, 64 * 1024);
        if (f.records.empty()) break;
        off = f.records.back().offset + 1;
        all.insert(all.end(), f.records.begin(), f.records.end());
    }
    CHECK_EQ(all.size(), static_cast<size_t>(kProducers * kBatches * kBatchSize));

    std::map<std::string, int> lastSeq;
    for (size_t i = 0; i < all.size(); ++i) {
        CHECK_EQ(all[i].offset, i);  // dense, no gaps or duplicates
        const int seq = std::stoi(all[i].value);
        auto it = lastSeq.find(all[i].key);
        if (it != lastSeq.end()) CHECK(seq == it->second + 1);  // per-producer order kept
        lastSeq[all[i].key] = seq;
    }
}

TEST(e2e_data_survives_broker_restart) {
    TempDir dir;
    uint16_t port;
    {
        Broker broker(testConfig(dir));
        broker.start();
        Client c("127.0.0.1", broker.port());
        c.createTopic("durable", 1);
        for (int i = 0; i < 100; ++i) c.produce("durable", 0, {{"", "msg-" + std::to_string(i)}});
        c.commitOffset("g", "durable", 0, 60);
        port = broker.port();
    }
    (void)port;
    Broker broker(testConfig(dir));
    broker.start();
    Client c("127.0.0.1", broker.port());
    auto f = c.fetch("durable", 0, 0, 1 << 20);
    CHECK_EQ(f.records.size(), 100u);
    CHECK_EQ(f.records[99].value, std::string("msg-99"));
    CHECK_EQ(*c.fetchOffset("g", "durable", 0), 60u);
}

TEST(e2e_malformed_request_gets_error_not_crash) {
    TempDir dir;
    Broker broker(testConfig(dir));
    const std::vector<uint8_t> garbage = {0x00};  // too short to even hold the header
    auto resp = broker.handle(garbage);
    ByteReader r(resp);
    r.u32();
    CHECK(static_cast<ErrorCode>(r.u16()) == ErrorCode::InvalidRequest);

    ByteWriter w;
    w.u16(999);  // unknown api key
    w.u32(7);
    auto resp2 = broker.handle(w.buffer());
    ByteReader r2(resp2);
    CHECK_EQ(r2.u32(), 7u);
    CHECK(static_cast<ErrorCode>(r2.u16()) == ErrorCode::InvalidRequest);
}
