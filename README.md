# Redis Server Engine (C++17)

A multithreaded, Redis-compatible server built on raw **POSIX sockets** with no Redis or networking libraries. It speaks RESP, so `redis-cli` connects to it directly.

![C++17](https://img.shields.io/badge/C%2B%2B-17-00599C?logo=cplusplus&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-3.13%2B-064F8C?logo=cmake&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-green)

The RESP parser, sorted sets, stream IDs, geohash encoding, SHA-256 and RDB reader are all implemented in this repository.

## Features

| Area | Commands |
|---|---|
| Server | `PING`, `ECHO`, `CONFIG GET` (`dir`, `dbfilename`), `INFO` |
| Strings and keys | `SET` (with `PX`), `GET`, `INCR`, `TYPE`, `KEYS *` |
| Lists | `RPUSH`, `LPUSH`, `LPOP`, `LLEN`, `LRANGE`, `BLPOP` |
| Sorted sets | `ZADD`, `ZREM`, `ZRANGE`, `ZRANK`, `ZSCORE`, `ZCARD` |
| Geospatial | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (`FROMLONLAT ... BYRADIUS`) |
| Streams | `XADD` (explicit or auto IDs), `XRANGE`, `XREAD` (`BLOCK`, `$`) |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |
| Security | `AUTH`, `ACL WHOAMI`, `ACL GETUSER`, `ACL SETUSER` |

## Quick start

**Requirements:** a C++17 compiler, CMake 3.13+, a POSIX system (Linux, macOS or WSL), and `redis-cli` as a client.

```bash
git clone https://github.com/mehta-aryan/redis-server-implementation.git
cd redis-server-implementation
cmake -B build -S .
cmake --build build
./build/redis
```

`./your_program.sh` builds and runs in one step, but requires `VCPKG_ROOT` to be set.

| Option | Default | Description |
|---|---|---|
| `--port <n>` | `6379` | Listening port |
| `--dir <path>` | `/tmp/redis-data` | Directory holding the RDB file |
| `--dbfilename <name>` | `dump.rdb` | RDB file loaded at startup |
| `--replicaof "<host> <port>"` | none | Run as a replica (one quoted argument) |

## Usage

```bash
redis-cli -p 6379

SET session abc PX 5000
ZADD leaderboard 100 alice 250 bob
ZRANGE leaderboard 0 -1
GEOADD cities 77.2090 28.6139 delhi 72.8777 19.0760 mumbai
GEODIST cities delhi mumbai km
XADD events * type login
BLPOP jobs 0          # blocks until another client runs: RPUSH jobs task1
```

To require a password, run `ACL SETUSER default >secret`. New connections must then `AUTH secret`.

## Architecture

```mermaid
flowchart LR
    C["Clients"] -->|TCP| A["Accept loop"]
    A --> T["One thread per client"]
    T --> P["Streaming RESP parser"]
    P --> D["Dispatcher<br/>auth, subscribe mode, MULTI"]
    D --> H["Command handlers"]
    H --> DB[("Shared database")]
    D -->|successful writes| R["Replicas"]
```

- **Parsing:** bytes are accumulated per connection and only complete RESP arrays are consumed, which handles commands split across packets and pipelined requests.
- **Dispatch:** one entry point enforces authentication and subscriber mode, queues commands during `MULTI`, and forwards successful writes to replicas.
- **Lifetime:** each connection is a `shared_ptr<Client>` owned by its thread. The replica list and blocked-client queues hold `weak_ptr`s, so they never keep a dead connection alive.

### Concurrency

Shared state is split across four mutexes:

| Mutex | Protects |
|---|---|
| `kv_mutex` | Keyspace (all value types) and blocked-client queues |
| `pubsub_mutex` | Channel subscriptions |
| `acl_mutex` | Users and password hashes |
| `replication_mutex` | Replica list and acknowledged offsets |

`BLPOP` and `XREAD BLOCK` sleep on a per-request `condition_variable` that releases `kv_mutex` while waiting. `WAIT` sleeps on a condition variable signaled by each replica `ACK`.

### Data structures

| Type | Representation | Key costs |
|---|---|---|
| Keyspace | `std::unordered_map` | O(1) average lookup |
| List | `std::deque` | O(1) push and pop |
| Sorted set | Hash map plus `std::set` of (score, member) | `ZADD` O(log N), `ZSCORE` O(1), `ZRANK` O(N) |
| Stream | `std::vector` of entries | O(1) amortized append, O(N) range reads |
| Geo | Sorted set scored by 52-bit geohash | `GEOSEARCH` O(N) with haversine filtering |

## Replication

```mermaid
sequenceDiagram
    participant R as Replica
    participant M as Master
    R->>M: PING, REPLCONF, PSYNC ? -1
    M->>R: FULLRESYNC and empty RDB
    M->>R: Propagated write commands
    M->>R: REPLCONF GETACK *
    R->>M: REPLCONF ACK offset
```

Propagation is asynchronous: the master does not wait for replicas before replying. `WAIT <numreplicas> <timeout-ms>` requests acknowledgments and blocks until enough replicas report the target offset or the timeout expires.

```bash
./build/redis --port 6379
./build/redis --port 6380 --replicaof "localhost 6379"

redis-cli -p 6379 SET x 100
redis-cli -p 6380 GET x
redis-cli -p 6379 WAIT 1 1000
```

## Project layout

```text
src/
├── commands/    # Dispatcher and one handler per command family
├── db/          # Shared state, value types, RDB loader
├── protocol/    # RESP parser
├── server/      # Accept loop, client loop, replica link
├── utils/       # Geohash, SHA-256, helpers
└── main.cpp     # Argument parsing and startup
```

## Testing

The repository has no automated test suite. Behavior can be checked manually with `redis-cli` using the usage and replication examples above.

## Limitations

**Replication**

- Replicas receive only writes made after they connect.
- Propagation is not serialized with execution, so concurrent writes can arrive out of order.
- Commands are forwarded verbatim: `XADD *` can produce different IDs on a replica, and `BLPOP` can stall the replication stream.
- Writes inside `EXEC` are not propagated, and replicas do not reject client writes.
- `GETACK` bytes are not added to the master offset, so `WAIT` can over-count after repeated calls.

**Server**

- `SIGPIPE` is not handled and `send()` results are not checked; writing to a disconnected peer can terminate the server.
- `EXEC` is not isolated from other clients.
- A write wakes at most one blocked client per key.
- One keyspace mutex and one thread per client limit scalability.
- RDB loading supports uncompressed or integer-encoded strings only.
- Expiry is lazy, and `DEL` and `EXPIRE` are not implemented.
- No TLS; passwords use unsalted SHA-256, and any authenticated user can change ACLs.

## License

MIT. See [LICENSE](LICENSE).