<div align="center">

# Redis Server Implementation in C++17

![C++](https://img.shields.io/badge/C%2B%2B-17-00599C?style=for-the-badge&logo=c%2B%2B&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-064F8C?style=for-the-badge&logo=cmake&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![Threads](https://img.shields.io/badge/Multi--Threaded-FF6B6B?style=for-the-badge)

### A Multi-Threaded Redis Server Built From Scratch

**Raw POSIX sockets, a hand-written RESP parser, blocking commands, and master-replica replication, all without a single Redis library**

 [Features](#-core-capabilities) • [Architecture](#-system-architecture) • [Technical Details](#-performance-characteristics)

</div>

---

## 🎯 Project Overview

This is a **working Redis server** written in C++17 that speaks the real Redis wire protocol, so the standard `redis-cli` connects to it out of the box. It serves strings, lists, sorted sets, streams, geospatial data, pub/sub and transactions. It supports master-replica replication with a synchronous `WAIT`, ACL-based authentication, and loads data from RDB files on startup.

No Redis libraries and no networking frameworks are used. Everything, from the socket loop to the protocol parser, the sorted set, the geohash math, SHA-256 and the RDB reader, is written by hand on top of the C++ standard library and POSIX.

### At a Glance

| | |
|---|---|
| **Commands** | 35+ across strings, lists, sorted sets, streams, geo, pub/sub, transactions, replication and ACL |
| **Concurrency** | Thread-per-client with `std::mutex` and `std::condition_variable` |
| **Replication** | `PSYNC` handshake, live write propagation, offset tracking, synchronous `WAIT` |
| **Protocol** | Streaming RESP parser with TCP fragmentation and pipelining support |
| **Written from scratch** | RESP parser, sorted set, geohash + haversine, SHA-256, RDB parser |
| **Dependencies** | None beyond the C++ standard library and POSIX threads |

### Why This Project Matters

As a **portfolio project for technical roles**, this demonstrates:

- ✅ **Low-level networking**: raw POSIX sockets and a streaming parser that correctly reassembles commands split across TCP packets
- ✅ **Real concurrency**: one thread per client, mutex-protected shared state, and condition variables so blocked clients (`BLPOP`, `XREAD`, `WAIT`) sleep instead of burning CPU
- ✅ **Distributed systems basics**: master-replica replication with the `PSYNC` handshake, write propagation, and acknowledgment tracking through `REPLCONF GETACK` / `ACK`
- ✅ **Algorithms and data structures**: sorted sets built from a hash map plus an ordered set, geohash bit interleaving, haversine distance, and a binary-format RDB parser
- ✅ **Clean architecture**: one handler per command family behind a single dispatcher, with protocol, storage and networking kept separate

---

## 🚀 Core Capabilities

### Data Structures & Commands

<table>
<tr>
<td width="50%">

**Strings**
- `SET` / `GET` with `PX` millisecond expiry
- `INCR` for atomic counters
- `TYPE`, `KEYS *` for inspection

**Lists** 
- `RPUSH`, `LPUSH` for queue/stack operations
- `LPOP` (with optional count), `LLEN`
- `LRANGE` with positive/negative indexing
- `BLPOP` with timeout *(blocking)*

**Streams**
- `XADD` with explicit or auto-generated IDs (`*`, `<ms>-*`)
- `XRANGE` for time-series queries
- `XREAD` with `BLOCK` and `$`

</td>
<td width="50%">

**Sorted Sets**
- `ZADD`, `ZREM` for updates
- `ZRANGE`, `ZRANK` for leaderboards
- `ZSCORE`, `ZCARD` for lookups

**Geospatial**
- `GEOADD`, `GEOPOS` for storing and reading coordinates
- `GEODIST` in `m`, `km`, `ft` or `mi`
- `GEOSEARCH ... FROMLONLAT ... BYRADIUS`

**Transactions**
- `MULTI` / `EXEC` / `DISCARD`
- Per-client command queue
- Queued commands run in order on `EXEC`

</td>
</tr>
</table>

### Advanced Features

| Feature | Implementation | Technical Highlight |
|---------|---------------|---------------------|
| **Pub/Sub** | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` | Subscriber mode restricts the command set; one client can hold many channels |
| **Replication** | Master-replica with `PSYNC` handshake | Live write propagation + synchronous `WAIT` using `REPLCONF GETACK` / `ACK` |
| **Persistence** | RDB file loading on startup | Parses metadata, database selectors, string values, and second/millisecond expiries |
| **Authentication** | `AUTH`, `ACL WHOAMI` / `GETUSER` / `SETUSER` | Passwords stored as SHA-256 hashes; unauthenticated clients get `NOAUTH` |
| **Server** | `PING`, `ECHO`, `CONFIG GET`, `INFO` | `CONFIG GET` reports `dir` and `dbfilename`; `INFO` reports replication fields |

---

## 🏗 System Architecture

### Thread-Per-Client Concurrency Model

```
┌─────────────────────────────────────────────────────────────────┐
│                         Redis Server                            │
│                                                                 │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐   │
│  │   Client 1   │      │   Client 2   │      │   Client N   │   │
│  │ std::thread  │      │ std::thread  │      │ std::thread  │   │
│  └──────┬───────┘      └──────┬───────┘      └──────┬───────┘   │
│         │                     │                     │           │
│         │ Per-Subsystem Locks │                     │           │
│         └─────────────────────┼─────────────────────┘           │
│                               ▼                                 │
│                 ┌─────────────────────────────┐                 │
│                 │   Shared Resources          │                 │
│                 ├─────────────────────────────┤                 │
│                 │ • kv_mutex                  │                 │
│                 │ • replication_mutex         │                 │
│                 │ • pubsub_mutex              │                 │
│                 │ • acl_mutex                 │                 │
│                 │ • Condition Variables       │                 │
│                 └─────────────────────────────┘                 │
└─────────────────────────────────────────────────────────────────┘
```

**Key Design Decisions:**

1. **Thread-Per-Client**: Each accepted connection gets a detached `std::thread` running `Client::handle_requests()`. The `Client` object is `shared_ptr`-managed and holds per-connection state: transaction queue, subscriptions, auth state, and the replica's acknowledged offset. This keeps per-client state naturally isolated.

2. **Per-Subsystem Locking**: `Database` uses a separate mutex for each subsystem instead of one global lock:
   - `kv_mutex` guards the keyspace (all data types) and the blocked-client queues, which makes every individual command atomic
   - `replication_mutex` guards the replica list and acknowledged offsets
   - `pubsub_mutex` guards channel subscriptions
   - `acl_mutex` guards users and password hashes

   No code path holds more than one of these at a time, so lock-ordering deadlocks cannot occur.

3. **Condition Variables**: Used for blocking operations without busy-waiting:
   - `BLPOP` / `XREAD`: each blocked client waits on its own `condition_variable` (with `kv_mutex`); writers call `notify_blocked_clients(key)` after pushing or adding
   - `WAIT`: waits on `wait_cv` (with `replication_mutex`), which is notified whenever a replica's `REPLCONF ACK` arrives

### Master-Replica Replication Architecture

```
                         ┌──────────────────────┐
                         │       MASTER         │
                         │                      │
                         │  master_replid       │
                         │  master_repl_offset  │
                         └──────────┬───────────┘
                                    │
                    ┌───────────────┼───────────────┐
                    │               │               │
                    ▼               ▼               ▼
            ┌───────────┐   ┌───────────┐   ┌───────────┐
            │ Replica 1 │   │ Replica 2 │   │ Replica N │
            │           │   │           │   │           │
            │ offset: X │   │ offset: Y │   │ offset: Z │
            └───────────┘   └───────────┘   └───────────┘
```

**Replication Flow:**

1. **Handshake** (the replica connects to the master before it starts accepting clients):
   ```
   Replica → Master: PING
   Replica → Master: REPLCONF listening-port <port>
   Replica → Master: REPLCONF capa psync2
   Replica → Master: PSYNC ? -1
   Master → Replica: +FULLRESYNC <replid> 0
   Master → Replica: <RDB payload>
   ```

2. **Command Propagation**:
   - After a successful write command (`SET`, `INCR`, `RPUSH`, `LPUSH`, `LPOP`, `BLPOP`, `ZADD`, `ZREM`, `GEOADD`, `XADD`), the master re-encodes it as a RESP array and writes it to every connected replica
   - Propagation is fire-and-forget, so the client's reply never waits on a replica
   - `master_repl_offset` grows by the byte length of each propagated command

3. **Offset Tracking**:
   - Each replica counts the bytes of master commands it has processed in `bytes_processed`
   - On `REPLCONF GETACK *` the replica replies with `REPLCONF ACK <offset>`
   - The master records each replica's last acknowledged offset on that replica's client object

4. **Synchronous Replication** (`WAIT <numreplicas> <timeout-ms>`):
   - The master sends `REPLCONF GETACK *` to all replicas, then blocks on a condition variable until enough replicas have acknowledged the master's offset at the time of the call, or the timeout expires
   - It returns the number of replicas that are caught up
   - If nothing has been propagated yet, it returns the number of connected replicas immediately

---

## 📊 Performance Characteristics

| Operation | Time Complexity | Notes |
|-----------|----------------|-------|
| `GET` / `SET` | O(1) average | `unordered_map` lookup under `kv_mutex` |
| `LPUSH` / `RPUSH` | O(1) per element | `std::deque` |
| `LPOP` | O(count) | `std::deque` |
| `LRANGE` | O(M) for M returned items | Random access on the deque |
| `ZADD` / `ZREM` | O(log N) | Hash map for scores + `std::set` for ordering |
| `ZSCORE` / `ZCARD` | O(1) | Served from the hash map / set size |
| `ZRANK` / `ZRANGE` | O(N) | Iterator walk over the ordered set |
| `XADD` | O(1) amortized | Append to a `std::vector` of entries |
| `XRANGE` / `XREAD` | O(N) | Linear scan of the stream |
| `GEOSEARCH` | O(N) | Scans every member of the key |
| `KEYS *` | O(N) | Full keyspace scan |
| Replication propagation | O(R) per write | R = replicas; one `send` per replica |

**Concurrency note**: the keyspace sits behind a single mutex, which keeps every command simple to reason about and individually atomic, while pub/sub, replication and ACL work use their own locks. Sharded locking is on the roadmap below.

---

## 🛠 Building & Running

### Prerequisites

```bash
# Required
- C++17 compiler (GCC 7+, Clang 5+)
- CMake 3.13+
- POSIX-compliant OS (Linux, macOS, WSL)

# Optional, for testing
- redis-cli
```

### Quick Start

```bash
# 1. Clone repository
git clone https://github.com/mehta-aryan/redis-server-implementation.git
cd redis-server-implementation

# 2. Build
cmake -B build -S .
cmake --build build

# 3. Run as a standalone master (listens on port 6379)
./build/redis

# 4. In another terminal, connect with redis-cli
redis-cli -p 6379
127.0.0.1:6379> SET hello world
OK
127.0.0.1:6379> GET hello
"world"
```

> `./your_program.sh [options]` builds and runs in one step, but it passes a vcpkg toolchain file to CMake, so it requires the `VCPKG_ROOT` environment variable to be set.

### Command-Line Options

| Option | Default | Description |
|--------|---------|-------------|
| `--port <n>` | `6379` | TCP port to listen on |
| `--dir <path>` | `/tmp/redis-data` | Directory containing the RDB file |
| `--dbfilename <name>` | `dump.rdb` | RDB file name |
| `--replicaof "<host> <port>"` | none | Run as a replica; host and port go in **one quoted argument** |

### Try It in 60 Seconds

**Expiring keys and transactions:**
```bash
127.0.0.1:6379> SET session abc PX 5000      # expires in 5 seconds
OK
127.0.0.1:6379> MULTI
OK
127.0.0.1:6379> SET counter 1
QUEUED
127.0.0.1:6379> INCR counter
QUEUED
127.0.0.1:6379> EXEC
1) OK
2) (integer) 2
```

**Leaderboard and geo queries:**
```bash
127.0.0.1:6379> ZADD leaderboard 100 alice 250 bob
(integer) 2
127.0.0.1:6379> ZRANGE leaderboard 0 -1
1) "alice"
2) "bob"
127.0.0.1:6379> GEOADD cities 77.2090 28.6139 delhi 72.8777 19.0760 mumbai
(integer) 2
127.0.0.1:6379> GEODIST cities delhi mumbai km   # about 1150 km
```

**Blocking operations (two terminals):**
```bash
# Terminal A: blocks until an item arrives
127.0.0.1:6379> BLPOP jobs 0

# Terminal B: wakes Terminal A immediately
127.0.0.1:6379> RPUSH jobs task1
(integer) 1
```

**Pub/Sub (two terminals):**
```bash
# Terminal A
127.0.0.1:6379> SUBSCRIBE news

# Terminal B
127.0.0.1:6379> PUBLISH news hello
(integer) 1
```

### Replication Demo

```bash
# Terminal 1: Start master on port 6379
./build/redis --port 6379

# Terminal 2: Start replica
./build/redis --port 6380 --replicaof "localhost 6379"

# Terminal 3: Write to the master, read from the replica
redis-cli -p 6379
127.0.0.1:6379> SET replicated_key "this will sync"
OK

redis-cli -p 6380
127.0.0.1:6380> GET replicated_key
"this will sync"  # ✅ Replicated successfully
```

**Synchronous replication with `WAIT`:**
```bash
# With 2 replicas running
redis-cli -p 6379
127.0.0.1:6379> SET x 100
OK
127.0.0.1:6379> WAIT 2 5000  # Wait for 2 replicas, 5 sec timeout
(integer) 2  # Both replicas acknowledged ✅
```

**Loading data from an RDB file:**
```bash
./build/redis --dir /tmp/redis --dbfilename dump.rdb
# Loads string keys, including their expiry times, on startup
```

---

## 📁 Project Structure

```
redis-server-implementation/
├── src/
│   ├── commands/               # One handler per command family (each .cpp has a matching .hpp)
│   │   ├── dispatcher.cpp      # Routing, auth/subscriber gating, MULTI queuing, write propagation
│   │   ├── cmd_admin.cpp       # PING, ECHO
│   │   ├── cmd_strings.cpp     # SET, GET, INCR
│   │   ├── cmd_keys.cpp        # TYPE, KEYS
│   │   ├── cmd_lists.cpp       # RPUSH, LPUSH, LPOP, LLEN, LRANGE, BLPOP
│   │   ├── cmd_zset.cpp        # ZADD, ZREM, ZRANGE, ZRANK, ZSCORE, ZCARD
│   │   ├── cmd_geo.cpp         # GEOADD, GEOPOS, GEODIST, GEOSEARCH
│   │   ├── cmd_stream.cpp      # XADD, XRANGE, XREAD
│   │   ├── cmd_tx.cpp          # MULTI, EXEC, DISCARD
│   │   ├── cmd_pubsub.cpp      # SUBSCRIBE, UNSUBSCRIBE, PUBLISH
│   │   ├── cmd_replication.cpp # INFO, REPLCONF, PSYNC, WAIT
│   │   ├── cmd_acl.cpp         # ACL WHOAMI, GETUSER, SETUSER
│   │   ├── cmd_auth.cpp        # AUTH
│   │   └── cmd_config.cpp      # CONFIG GET
│   │
│   ├── db/                     # Data layer
│   │   ├── database.cpp        # Shared state: keyspace, mutexes, users, replicas
│   │   ├── object.hpp          # Value types (string, list, sorted set, stream)
│   │   ├── rdb_loader.cpp      # RDB binary format parser
│   │   └── structs/            # Data structure operations
│   │       ├── redis_list.hpp
│   │       ├── redis_stream.hpp
│   │       ├── redis_string.hpp
│   │       └── redis_zset.hpp
│   │
│   ├── protocol/
│   │   └── parser.cpp          # Streaming RESP array parser
│   │
│   ├── server/
│   │   ├── server.cpp          # Accept loop, replica handshake, replication stream
│   │   └── client.cpp          # Per-connection state and request loop
│   │
│   ├── utils/
│   │   ├── geohash.cpp         # 52-bit geohash encode/decode, haversine distance
│   │   ├── sha256.cpp          # SHA-256 implementation
│   │   └── utils.cpp           # Time, upper-casing, and hex helpers
│   │
│   └── main.cpp                # Entry point, argument parsing
│
├── CMakeLists.txt              # Build configuration (executable: build/redis)
├── your_program.sh             # Build-and-run helper (requires VCPKG_ROOT)
├── LICENSE
└── README.md                   # This file
```

**Design Principles**:
- **Separation of Concerns**: Commands, protocol, storage, and networking are isolated
- **Single Responsibility**: Each `.cpp` file handles one domain
- **Extensibility**: A new command needs a handler in `commands/`, an entry in `CMakeLists.txt`, and a route in `dispatcher.cpp`

---

## 🎓 Key Learning Outcomes

### Systems Programming
- Raw socket programming with `socket()`, `bind()`, `listen()`, `accept()`, `recv()` and `send()`
- Turning a byte stream into commands: incremental buffering, partial reads, and pipelining
- RAII and `shared_ptr` for connection lifetime; threads through `std::thread` (POSIX threads)

### Distributed Systems
- **Replication protocol**: handshake, command propagation, and offset-based acknowledgment
- **Consistency trade-offs**: asynchronous propagation vs. `WAIT`, which narrows but does not eliminate the window for data loss

### Concurrency & Parallelism
- Thread-per-client vs. event-driven designs, and why thread-per-client is the simpler starting point
- Mutex-protected shared state with no nested lock acquisition
- `std::condition_variable` with timeouts for blocking commands

### Data Structures & Algorithms
- Sorted sets built from a hash map plus an ordered set
- Geohash bit interleaving and haversine distance
- RDB binary format parsing and SHA-256

### Software Engineering
- Modular architecture with a single dispatch point
- CMake build with no external dependencies
- MIT-licensed, readable codebase

---

## 🧭 Scope & Roadmap

**Current scope**
- **Concurrency**: thread-per-client with a single keyspace lock keeps the model simple and every command atomic
- **Replication**: replicas receive all writes issued after they connect; the handshake sends an empty RDB payload
- **Transactions**: `EXEC` runs queued commands in order
- **Persistence**: RDB loading of string keys with expiry
- **Expiry**: lazy, checked when a key is accessed; `SET` supports `PX`
- **Protocol**: RESP arrays of bulk strings, which is what `redis-cli` and client libraries send

**Roadmap**
- Add `DEL`, `EXPIRE`, and active expiry
- Full resync by serializing the live dataset to an RDB payload
- Fully isolated `EXEC` that also propagates to replicas
- RDB snapshots (`SAVE` / `BGSAVE`), reading non-string types, and AOF
- `epoll` / `kqueue` event loop and sharded or per-key locking
- Automated unit and integration tests, plus `redis-benchmark` results

---

## 📞 Contact & Links

**Developer**: Aryan Mehta  
**Repository**: [github.com/mehta-aryan/redis-server-implementation](https://github.com/mehta-aryan/redis-server-implementation)  
**LinkedIn**: [Connect with me](https://linkedin.com/in/aryan-mehta-swe)  

---

## 📄 License

MIT License - feel free to use this code for learning or as reference.

---

<div align="center">

**Built with passion for systems programming and distributed systems**

⭐ Star this repo if you find it useful! ⭐

[Report Bug](https://github.com/mehta-aryan/redis-server-implementation/issues) • [Request Feature](https://github.com/mehta-aryan/redis-server-implementation/issues)

</div>
