// kestrel-broker: run a Kestrel broker.
//   kestrel-broker [--host 0.0.0.0] [--port 9092] [--data ./data] [--broker-id 0] [--workers 8]
//             [--segment-bytes 67108864] [--index-interval 4096] [--flush-every 0]
//             [--retention-bytes -1] [--retention-ms -1] [--retention-check-ms 5000]
//             [--min-insync 1] [--ack-timeout-ms 5000] [--replica-lag-ms 10000]
//             [--leader host:port]        (static follower of that leader; manual failover)
//             [--peers id@host:port,...]  (clustered: automatic leader election among the peers)
//             [--advertised-host H] [--heartbeat-ms 100] [--election-timeout-ms 600]

#include <pthread.h>
#include <signal.h>

#include <iostream>

#include "args.h"
#include "kestrel/broker.h"

int main(int argc, char** argv) {
    Args args(argc, argv);
    if (args.has("help")) {
        std::cout << "usage: kestrel-broker [--host H] [--port P] [--data DIR] [--broker-id N] [--workers N]\n"
                     "                 [--segment-bytes N] [--index-interval N] [--flush-every N]\n"
                     "                 [--retention-bytes N] [--retention-ms N] [--retention-check-ms N]\n"
                     "                 [--min-insync N] [--ack-timeout-ms N] [--replica-lag-ms N]\n"
                     "                 [--leader HOST:PORT]\n"
                     "                 [--peers ID@HOST:PORT,...] [--advertised-host H] [--heartbeat-ms N]\n"
                     "                 [--election-timeout-ms N]\n";
        return 0;
    }

    kestrel::BrokerConfig cfg;
    cfg.host = args.get("host", "0.0.0.0");
    cfg.port = static_cast<uint16_t>(args.getInt("port", 9092));
    cfg.dataDir = args.get("data", "./data");
    cfg.partition.segmentBytes = static_cast<uint64_t>(args.getInt("segment-bytes", 64ll * 1024 * 1024));
    cfg.partition.indexIntervalBytes = static_cast<size_t>(args.getInt("index-interval", 4096));
    cfg.partition.flushEveryMessages = static_cast<uint32_t>(args.getInt("flush-every", 0));
    cfg.partition.replicaLagMs = args.getInt("replica-lag-ms", 10000);
    cfg.brokerId = static_cast<uint32_t>(args.getInt("broker-id", 0));
    cfg.workerThreads = static_cast<size_t>(args.getInt("workers", 8));
    cfg.retentionBytes = args.getInt("retention-bytes", -1);
    cfg.retentionMs = args.getInt("retention-ms", -1);
    cfg.retentionCheckMs = args.getInt("retention-check-ms", 5000);
    cfg.minInsyncReplicas = static_cast<uint32_t>(args.getInt("min-insync", 1));
    cfg.ackTimeoutMs = args.getInt("ack-timeout-ms", 5000);
    if (args.has("leader")) {
        const std::string leader = args.get("leader");
        const auto colon = leader.rfind(':');
        if (colon == std::string::npos) {
            std::cerr << "--leader must be HOST:PORT\n";
            return 2;
        }
        cfg.leaderHost = leader.substr(0, colon);
        cfg.leaderPort = static_cast<uint16_t>(std::stoi(leader.substr(colon + 1)));
    }

    cfg.advertisedHost = args.get("advertised-host", cfg.host == "0.0.0.0" ? "127.0.0.1" : cfg.host);
    cfg.heartbeatMs = args.getInt("heartbeat-ms", 100);
    cfg.electionTimeoutMs = args.getInt("election-timeout-ms", 600);
    if (args.has("peers")) {
        if (args.has("leader")) {
            std::cerr << "use either --leader or --peers\n";
            return 2;
        }
        std::string list = args.get("peers");
        size_t pos = 0;
        while (pos <= list.size()) {
            const size_t comma = list.find(',', pos);
            const std::string item = list.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
            const auto at = item.find('@');
            const auto colon = item.rfind(':');
            if (at == std::string::npos || colon == std::string::npos || colon < at) {
                std::cerr << "--peers entries must be ID@HOST:PORT\n";
                return 2;
            }
            cfg.peers.push_back({static_cast<uint32_t>(std::stoul(item.substr(0, at))), item.substr(at + 1, colon - at - 1),
                                 static_cast<uint16_t>(std::stoi(item.substr(colon + 1)))});
            if (comma == std::string::npos) break;
            pos = comma + 1;
        }
    }

    // Block SIGINT/SIGTERM in every thread, then wait for them synchronously below.
    sigset_t sigs;
    sigemptyset(&sigs);
    sigaddset(&sigs, SIGINT);
    sigaddset(&sigs, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &sigs, nullptr);
    signal(SIGPIPE, SIG_IGN);

    try {
        kestrel::Broker broker(cfg);
        broker.start();
        std::cout << "Kestrel broker listening on " << cfg.host << ":" << broker.port()
                  << " (broker id " << cfg.brokerId << ", data dir " << cfg.dataDir.string() << ", "
                  << (cfg.clustered() ? "clustered, " + std::to_string(cfg.peers.size()) + " peers, automatic election"
                      : cfg.isFollower() ? "follower of " + cfg.leaderHost + ":" + std::to_string(cfg.leaderPort)
                                         : std::string("leader"))
                  << ")" << std::endl;

        int sig = 0;
        sigwait(&sigs, &sig);
        std::cout << "\nshutting down..." << std::endl;
        broker.stop();
    } catch (const std::exception& e) {
        std::cerr << "fatal: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
