// kestrel-consume: print messages as "offset<TAB>key<TAB>value".
//   kestrel-consume --topic orders [--partition 0] [--from earliest|latest|N]
//              [--group G] [--follow] [--max-bytes 1048576]
// With --group, consumption resumes from the group's committed offset and commits progress.

#include <chrono>
#include <iostream>
#include <thread>

#include "args.h"
#include "kestrel/client.h"

int main(int argc, char** argv) {
    Args args(argc, argv);
    const std::string topic = args.require("topic");
    const auto partition = static_cast<uint32_t>(args.getInt("partition", 0));
    const std::string group = args.get("group", "");
    const std::string from = args.get("from", "earliest");
    const bool follow = args.has("follow");
    const auto maxBytes = static_cast<uint32_t>(args.getInt("max-bytes", 1 << 20));

    try {
        kestrel::Client client(args.get("host", "127.0.0.1"), static_cast<uint16_t>(args.getInt("port", 9092)));

        uint64_t offset = 0;
        std::optional<uint64_t> committed;
        if (!group.empty()) committed = client.fetchOffset(group, topic, partition);
        if (committed) {
            offset = *committed;
        } else if (from == "latest") {
            offset = client.listOffsets(topic, partition).highWatermark;
        } else if (from == "earliest") {
            offset = client.listOffsets(topic, partition).logStart;  // older data may be deleted by retention
        } else {
            offset = std::stoull(from);
        }
        std::cerr << "consuming " << topic << "-" << partition << " from offset " << offset << "\n";

        while (true) {
            const auto res = client.fetch(topic, partition, offset, maxBytes);
            for (const auto& rec : res.records) {
                std::cout << rec.offset << '\t' << rec.key << '\t' << rec.value << '\n';
            }
            if (!res.records.empty()) {
                offset = res.records.back().offset + 1;
                if (!group.empty()) client.commitOffset(group, topic, partition, offset);
                std::cout.flush();
                continue;
            }
            if (!follow) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
