// kestrel-produce: send each line of stdin as a message.
//   echo "hello" | kestrel-produce --topic orders [--partition -1] [--key K] [--create 3] [--batch 100] [--acks 1|all]

#include <iostream>
#include <string>
#include <vector>

#include "args.h"
#include "kestrel/client.h"

int main(int argc, char** argv) {
    Args args(argc, argv);
    const std::string topic = args.require("topic");
    const auto partition = static_cast<int32_t>(args.getInt("partition", -1));
    const std::string key = args.get("key", "");
    const auto batchSize = static_cast<size_t>(args.getInt("batch", 100));
    const int16_t acks = args.get("acks", "1") == "all" ? kestrel::kAcksAll : kestrel::kAcksLeader;

    try {
        kestrel::Client client(args.get("host", "127.0.0.1"), static_cast<uint16_t>(args.getInt("port", 9092)));
        if (args.has("create")) {
            try {
                client.createTopic(topic, static_cast<uint32_t>(args.getInt("create", 1)));
                std::cerr << "created topic " << topic << "\n";
            } catch (const kestrel::KafkaError& e) {
                if (e.code() != kestrel::ErrorCode::TopicExists) throw;
            }
        }

        std::vector<kestrel::Record> batch;
        size_t total = 0;
        auto sendBatch = [&] {
            if (batch.empty()) return;
            const auto res = client.produce(topic, partition, batch, acks);
            std::cerr << "sent " << batch.size() << " -> partition " << res.partition << " offsets "
                      << res.baseOffset << ".." << res.baseOffset + batch.size() - 1 << "\n";
            total += batch.size();
            batch.clear();
        };

        std::string line;
        while (std::getline(std::cin, line)) {
            batch.push_back({key, line});
            if (batch.size() >= batchSize) sendBatch();
        }
        sendBatch();
        std::cerr << "done: " << total << " messages\n";
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
