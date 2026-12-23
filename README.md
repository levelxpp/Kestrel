# Kestrel

[![CI](https://github.com/levelxpp/Kestrel/actions/workflows/ci.yml/badge.svg)](https://github.com/levelxpp/Kestrel/actions/workflows/ci.yml)

**Kestrel** is a Kafka-style distributed commit log written from scratch in C++20, with no dependencies
beyond the standard library and Linux system calls.

- **Custom binary protocol** over TCP (length-prefixed frames, big-endian, correlation ids)
- **epoll event loop + worker pool**: one non-blocking I/O thread serves 1,000+ connections;
  requests on a connection are pipelined and answered in order, with backpressure
- **Partitioned, segmented, append-only storage** with sparse offset indexes
- **Zero-copy reads**: consumers and followers are served straight from the page cache with
  `sendfile()`, because records use the same format on disk and on the wire
- **Crash recovery**: CRC-checked records, torn-write truncation, index rebuild
- **Leader–follower replication**: pull-based, long-polling multi-partition fetches, ISR
  tracking, high watermark, `acks=1` / `acks=all`, `min.insync.replicas`
- **Automatic leader election** (`--peers`): a Raft-style protocol with persisted epochs and
  votes, randomised election timeouts, heartbeats, check-quorum, leader stickiness, epoch
  fencing and leader-epoch based truncation of a returning ex-leader's divergent tail.
  Measured: **0 acknowledged writes lost over 20 leader kills and 20 leader partitions**,
  writes resume in **~1 s median**
- **Idempotent producer**: (producer id, sequence) per batch; a retry after a timeout or a
  failover returns the original offset instead of writing twice (**0 duplicates**, was 14)
- **Fault injection**: brokers can be cut off from each other (`setPartitionedFrom`), used by a
  Jepsen-style randomized partition test and by `kestrel-failover --nemesis partition`
- **Retention** by size and by age, safe for in-flight reads
- **Consumer groups**: committed offsets persisted atomically
- Client library (incl. a failover-aware, idempotent `ClusterClient`), CLI tools, benchmarks,
  and **46 tests** (clean under ASan, UBSan and TSan)

```
 Producers / Consumers                    LEADER (broker 0)                         FOLLOWER (broker 1)
 ─────────────────────                    ─────────────────                         ───────────────────
        │ TCP                ┌───────────────────────────────────┐
        ├──────────────────▶ │ epoll I/O thread ──▶ worker pool  │ ◀── ReplicaFetch ── ReplicaFetcher thread
        │                    │      ▲  sendfile()      │         │     (long-poll,      appends leader bytes,
        │ ◀──────────────────│──────┘                  ▼         │──── all partitions) adopts leader's HW
        │                    │  LogManager ─ topic-N/ segments    │ ───────────────────▶ data/topic-N/...
        │                    │  OffsetStore  ISR + high watermark │
        │                    │  retention thread                  │
                             └───────────────────────────────────┘
```

## Build and test

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
./build/kestrel_tests
```

Needs Linux (epoll, sendfile, eventfd), CMake ≥ 3.16 and a C++20 compiler (tested with GCC 13).
Sanitizer builds:

```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined"
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS="-fsanitize=thread"
```

## Try it

```bash
# A leader that requires 2 in-sync replicas for acks=all, and a follower
./build/kestrel-broker --port 9201 --data ./data-leader --min-insync 2 &
./build/kestrel-broker --port 9202 --data ./data-follower --broker-id 1 --leader 127.0.0.1:9201 &

printf "pay-1\npay-2\n" | ./build/kestrel-produce --port 9201 --topic payments --create 1 --partition 0 --acks all
./build/kestrel-consume --port 9202 --topic payments --partition 0      # read from the follower
echo x | ./build/kestrel-produce --port 9202 --topic payments           # -> NotLeader

# Manual failover: kill the leader, restart the follower without --leader
kill -9 %1; kill %2; ./build/kestrel-broker --port 9202 --data ./data-follower --broker-id 1 &

# Retention: keep about 8 KB per partition
./build/kestrel-broker --port 9203 --data ./data-r --segment-bytes 4096 --retention-bytes 8192 &
seq 1 1000 | ./build/kestrel-produce --port 9203 --topic logs --create 1 --partition 0
./build/kestrel-consume --port 9203 --topic logs --from earliest         # starts at the new log start

# Consumer groups resume where they stopped
./build/kestrel-consume --port 9201 --topic payments --group billing

# Benchmark (add --acks all for replicated writes, --idle-connections 1000 for many clients)
./build/kestrel-bench --port 9201 --messages 1000000 --size 100 --batch 100 --producers 4
```

`kestrel-broker --help` lists every option.

## Design

### Wire protocol (`include/kestrel/protocol.h`)

Frames are `[u32 length][payload]`. Requests carry `[u16 apiKey][u32 correlationId]`;
responses carry `[u32 correlationId][u16 errorCode]`, then the body or an error message.

| API | Request | Response |
|---|---|---|
| CreateTopic | `str topic, u32 partitions` | – |
| Produce | `str topic, i32 partition, i16 acks, u32 n, n×{bytes key, bytes value}` | `u32 partition, u64 baseOffset` |
| Fetch | `str topic, u32 partition, u64 offset, u32 maxBytes` | `u64 highWatermark, u64 logStart, u32 nBytes, <raw records>` |
| ReplicaFetch | `u32 replicaId, u32 maxWaitMs, u32 maxBytesPerPartition, u32 n, n×{str topic, u32 partition, u64 offset, u64 knownHW}` | `u32 n, n×{str topic, u32 partition, u16 error, u64 HW, u64 logStart, u32 nBytes, <raw records>}` |
| ListOffsets | `str topic, u32 partition` | `u64 logStart, u64 highWatermark, u64 logEnd` |
| CommitOffset / FetchOffset | `str group, str topic, u32 partition[, u64 offset]` | `[u64 offset]` |
| Metadata | – | `u32 n, n×{str topic, u32 partitions}` |

Partition for `partition = -1`: FNV-1a hash of the key (stable across builds), or round-robin.
Limits (16 MiB frames, 1 MiB records, 100k records per batch) protect the broker from bad clients.

### Storage (`segment.cpp`, `partition.cpp`, `record_codec.cpp`)

- A partition is a directory of segments: `00000000000000052113.log` + `.index`. Only the last
  segment is written; past `--segment-bytes` it is fsynced and a new one starts.
- Record: `[u64 offset][u32 bodyLen][u32 crc32]` + body `[i64 ts][u32 klen][key][u32 vlen][value]`.
- A produce batch is encoded into one buffer and written with a single `pwrite`.
- The sparse index has an entry about every 4 KiB. A lookup binary-searches it, then scans
  forward through a 64 KiB read window, parsing only the 16-byte headers.

### Zero-copy fetch

The broker never decodes records to serve them. `Partition::slice()` finds a byte range of
whole records within one segment (capped by `maxBytes` and by the HW for consumers or the log
end for followers). The response is a list of chunks, either in-memory bytes or a file range,
and the I/O thread sends file ranges with `sendfile()`. Clients CRC-check every record they
receive, so integrity is verified end to end.

Segments are `shared_ptr`s held by in-flight responses, so retention can delete a segment while
it is being sent: the file is unlinked but the open descriptor keeps the data readable.

### Networking: epoll event loop (`server.cpp`)

- One I/O thread runs a level-triggered `epoll` loop over a non-blocking listening socket, all
  client sockets and an `eventfd`. It accepts, reads, splits frames and writes responses.
- A worker pool runs the handlers (disk I/O, `acks=all` waits, long-polls), so slow requests
  never block the I/O thread. Workers return responses through a queue and wake the loop via
  the `eventfd`.
- **Ordering and backpressure**: each connection has at most one request in flight, so
  pipelined requests are answered in order. While one is in flight and another complete frame
  is already buffered, the connection stops reading (EPOLLIN off), and TCP flow control pushes
  back on the client.
- Partial writes (`EAGAIN`) switch the connection to EPOLLOUT and resume mid-chunk, including
  mid-`sendfile`. Oversized frames, half-closed and reset connections are handled.

### Durability and crash recovery

- On startup the active segment is fully scanned: offset sequence, length bounds, CRC-32 and
  layout are checked, the log is truncated at the first bad record, and the index is rebuilt.
  Older segments trust their index and only scan the tail.
- The log is written before the index, so a crash between the two is repaired by the rebuild.
- `--flush-every N` fsyncs every N messages; by default flushing is left to the OS, as in Kafka,
  which relies on replication for durability. Consumer offsets use temp file → fsync → `rename`.

### Replication (`broker.cpp`, `partition.cpp`)

- **Pull-based**: a follower (`--leader host:port`) mirrors every topic. One `ReplicaFetch`
  covers all partitions and **long-polls**: the leader holds it until there is new data, a HW
  change the follower hasn't seen, or a new topic, up to 500 ms. Replicated records are appended
  byte for byte (same offsets, timestamps and CRCs) after validation.
- **ISR**: the leader records each follower's fetch offset. A follower counts as caught up if it
  has everything the leader had at its previous fetch, or if an empty long-poll was answered,
  Kafka's rule. Followers not caught up within `--replica-lag-ms` leave the ISR. New partitions
  start with all known followers in their ISR.
- **High watermark** = lowest log end offset among the ISR. Consumers only see records below
  it, and followers adopt the leader's HW. The leader's HW never moves backwards.
- **acks**: `acks=1` replies after the leader's write. `acks=all` is refused with
  `NotEnoughReplicas` if the ISR is smaller than `--min-insync`, otherwise it waits until the
  HW covers the batch, or returns `RequestTimedOut` (the data *is* on the leader, as in Kafka).
- If a follower's log stops matching (the leader deleted data it never fetched, or it is ahead
  after a leader change), it resets to the leader's log start and re-fetches.
- Followers reject writes with `NotLeader`. Failover is **manual** (restart a follower without
  `--leader`); there is no controller or automatic leader election.

### Retention

A background thread deletes the oldest inactive segments while a partition exceeds
`--retention-bytes`, or while a segment's newest record is older than `--retention-ms`. It never
deletes the active segment or data above the high watermark. Consumers that fall behind get
`OffsetOutOfRange` and can restart from `ListOffsets.logStart` (`kestrel-consume --from earliest`).

## Automatic leader election (`cluster.cpp`)

Start every broker with the others as `--peers`; no broker is configured as leader:

```bash
./build/kestrel-broker --port 9101 --broker-id 1 --data ./b1 --min-insync 2 --peers 2@127.0.0.1:9102,3@127.0.0.1:9103 &
./build/kestrel-broker --port 9102 --broker-id 2 --data ./b2 --min-insync 2 --peers 1@127.0.0.1:9101,3@127.0.0.1:9103 &
./build/kestrel-broker --port 9103 --broker-id 3 --data ./b3 --min-insync 2 --peers 1@127.0.0.1:9101,2@127.0.0.1:9102 &
# kill -9 the leader: another broker is elected within about a second
```

- **Epochs and votes** (Raft terms). Each broker persists `(epoch, votedFor, lastEpoch)` with
  fsync + rename before replying, so it never votes twice in an epoch, even across a crash.
- **Elections.** Followers expect a heartbeat (or a successful replica fetch) from the leader.
  After a random timeout in `[T, 2T)` (default T = 600 ms) a follower bumps the epoch and asks
  for votes; a majority wins. Voters that heard from a live leader within T ignore candidates
  (*leader stickiness*), so a broker that was briefly cut off cannot disrupt a healthy cluster.
- **Keeping committed data.** A vote goes only to a candidate whose `lastEpoch` is newer, or
  equal with a log end ≥ the voter's in *every* partition. A committed (`acks=all`) record is on
  every in-sync replica and a winner needs a majority, so the winner has every committed record.
  Because followers can be ahead on different partitions (A on p0, B on p1), which would make
  both lose, a would-be candidate first copies what its same-epoch peers have and it lacks
  (*peer catch-up*).
- **Check-quorum.** A leader that cannot reach a majority for T steps down and stops taking
  writes, so a partitioned ex-leader does not keep acknowledging `acks=1` writes.
- **Fencing.** Replica fetches carry the epoch: a stale leader that sees a newer epoch steps down
  and old-epoch requests get `FencedLeaderEpoch`. Pending `acks=all` waits end when a leader
  steps down.
- **Divergent tails.** Every partition keeps a leader-epoch cache (epoch → first offset). A
  broker that starts following a new leader fetches the leader's cache, finds where the logs
  diverge (like Kafka's `OffsetsForLeaderEpoch`) and truncates its tail before fetching.
- **New leader HW.** The replicas that voted are seeded as in sync at the old HW, so the HW does
  not jump ahead of them and `acks=all` does not wait for brokers that are down.
- **Clients.** `LeaderInfo` tells any broker's view of the leader; `ClusterClient` retries
  `NotLeader`, `FencedLeaderEpoch`, timeouts and dead connections on the new leader.
- **Topics are committed too.** In clustered mode `CreateTopic` answers only once enough
  followers (`min.insync - 1`) have fetched the new partitions, and a voter refuses a candidate
  that lacks one of its partitions, so a leader change cannot lose a topic.

### Idempotent producer

`ClusterClient` gives every batch a `(producerId, sequence)` per partition and resends the same
pair on every retry. The leader keeps the last batch of each producer per partition: a repeat
of it returns the original offset without writing, a gap is refused with `OutOfOrderSequence`.
The leader sends these entries to followers along with the records they fetch (in the
`ReplicaFetch` response), so a new leader keeps recognising retries after a failover. The table
is snapshotted to disk at most once a second and on clean shutdown; on an unknown outcome the
client switches to a new producer id (like Kafka's producer epoch bump).

### Network partitions (Jepsen-style)

`Broker::setPartitionedFrom(ids)` drops all broker-to-broker traffic with those peers in both
directions, while clients can still reach the broker: the classic "minority leader" situation.
`cluster_survives_random_network_partitions` isolates the leader or a random follower six times
while a client writes with `acks=all`, then checks that every acknowledged write is present
exactly once and that all replicas hold identical logs.

**Failover benchmark** (`kestrel-failover`, 3 brokers on one 2-vCPU VM, defaults T = 600 ms,
heartbeat 100 ms, `acks=all`, `min.insync=2`, idempotent producer): a producer writes
continuously while the leader is killed 20 times (restarted 1 s later), or, with
`--nemesis partition`, cut off from the other brokers for 3 s 20 times.

| Metric | 20 leader kills | 20 leader partitions |
|---|---|---|
| Time to next acknowledged write | median ~0.9 s, max ~1.1 s | median ~1.0 s, max ~1.8 s |
| Acknowledged writes | ~485,000 | ~656,000 |
| Acknowledged writes lost | **0** | **0** |
| Duplicates from client retries | **0** | **0** |
| Replicas converged to identical logs | yes | yes |

## Benchmarks

`kestrel-bench` against brokers on the same **2-vCPU cloud VM** over loopback (clients, leader and
follower all compete for the same 2 cores), Release build, 100-byte messages unless stated, no fsync.

**Single broker**

| Scenario | Throughput | Latency per request |
|---|---|---|
| Produce, batch 100, 4 producers, **+1,000 extra open connections** | ~1.33M msgs/s (127 MB/s) | p50 262 µs, p99 731 µs |
| Produce 1 KiB messages, batch 100, 4 producers | ~329k msgs/s (321 MB/s) | p50 1.0 ms, p99 3.0 ms |
| Produce, batch 1, 1 producer | ~14k msgs/s | p50 71 µs, p99 115 µs |
| Consume (zero-copy), 4 partitions | **~3.58M msgs/s** (342 MB/s) | – |
| Consume 1 KiB messages | ~445k msgs/s (434 MB/s) | – |

**Leader + follower, `--min-insync 2`** (every `acks=all` reply waited for the follower)

| Scenario | Throughput | Latency per request |
|---|---|---|
| `acks=all`, batch 1 | ~6.7k msgs/s | p50 145 µs, p99 299 µs |
| `acks=all`, batch 100, 4 producers | ~631k msgs/s (60 MB/s) | p50 602 µs, p99 1.0 ms |
| `acks=1`, batch 1 | ~11k msgs/s | p50 82 µs, p99 184 µs |
| `acks=1`, batch 100, 4 producers | ~920k msgs/s (88 MB/s) | p50 301 µs, p99 2.1 ms |

After the run the leader's and follower's data directories were byte-identical in size
(108,445,008 bytes each). An idle leader/follower pair uses ~0% CPU (there is a regression test for this).

The epoll design trades some peak single-broker produce throughput for scalability: on 2 cores,
handing each request from the I/O thread to a worker costs more than the earlier
thread-per-connection version (~2.6M msgs/s with 4 clients), but it serves 1,000+ connections
with a fixed number of threads, and zero-copy fetch doubled consume throughput.
Numbers vary by machine; run `kestrel-bench` on yours.

## Tests (`tests/`, 46 tests)

- **Protocol**: encoding, round-trips, truncated input, CRC-32 and FNV-1a check values.
- **Storage**: append/read, sparse-index lookups, `maxBytes`, segment rolling, cross-segment
  reads, restart, torn-write truncation, CRC-detected corruption, topic rediscovery, offsets.
- **epoll / zero-copy**: 1,000 concurrent connections, 50 pipelined requests answered in order,
  half frames and a 100 MB frame header, a 3.5 MB `sendfile` fetch through a 64 KiB receive window.
- **Retention**: by size, by age, a deletion during an in-flight read, the background thread.
- **Replication**: byte-for-byte mirroring including topics created later, writes rejected on
  followers, `acks=all` refused without enough ISR and waiting when there is, HW hiding
  uncommitted records, ISR shrinking after a follower dies, follower restart and reset after
  leader retention, new topics starting with followers in the ISR, a follower joining an empty
  cluster, follower consumers seeing data promptly, no busy-looping when idle.
- **Leader election**: exactly one agreed leader, failover with no acknowledged write lost and
  the client finding the new leader, a returning ex-leader truncating its divergent tail, a
  leader without quorum refusing writes, epochs surviving restarts, repeated leader kills with
  all replicas converging, idempotent retries recognised across a failover, a new topic
  surviving the immediate loss of its leader, random network partitions (Jepsen-style).
- **End to end**: full produce/fetch/commit flow and error codes, key partitioning, 8 concurrent
  producers (dense offsets, per-producer order), restart durability, malformed requests.

## Known limitations

- In static mode (`--leader`) failover is manual; use `--peers` for automatic election.
- One leader per cluster: all partitions are led by the same broker.
- Cluster membership is static (no adding/removing brokers at runtime).
- Producer state is snapshotted once a second: after a crash (not a clean stop), a retry of a
  batch written in the last second before the crash can be stored twice.
- Partition tests inject faults inside one process; they have not been run across machines.
- Consumer-group offsets are not replicated.
- A restarted leader assumes everything on disk is committed (the HW is not persisted).
- One in-flight request per connection; a long-poll occupies a worker thread.

## Project layout

```
include/kestrel/  bytes, crc32, protocol, record, record_codec, segment, partition,
                    log_manager, offset_store, server, broker, client, net, fd
src/                implementation
tools/              kestrel-broker, kestrel-produce, kestrel-consume, kestrel-bench, kestrel-failover
tests/              test framework + protocol, storage, e2e and feature tests
```
