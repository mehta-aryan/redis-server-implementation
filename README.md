<div align="center">

# Redis Server Implementation in C++17

![C++](https://img.shields.io/badge/C%2B%2B-17-00599C?style=for-the-badge&logo=c%2B%2B&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-064F8C?style=for-the-badge&logo=cmake&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![Threads](https://img.shields.io/badge/Multi--Threaded-FF6B6B?style=for-the-badge)

### A Multi-Threaded Redis Server Built From Scratch

**Systems programming and replication, implemented without any Redis libraries**

 [Features](#-core-capabilities) • [Architecture](#-system-architecture) • [Technical Details](#-performance-characteristics)

</div>

---

## 🎯 Project Overview

This is a **working Redis server** written in modern C++17, built from scratch without using any Redis libraries. It speaks the Redis Serialization Protocol (RESP), supports master-replica replication with synchronous acknowledgment through `WAIT`, and loads persistent data from RDB files.

### Why This Project Matters

As a **portfolio project for technical roles**, this demonstrates:

- ✅ **Low-level systems programming** with raw POSIX sockets and manual buffer handling
- ✅ **Distributed systems fundamentals** including replication, offset tracking, and consistency trade-offs
- ✅ **Concurrency** using a thread-per-client model with fine-grained locking
- ✅ **Protocol implementation** with a custom streaming parser that handles TCP fragmentation
- ✅ **Modular design** built through 90+ incremental stages, each verified by automated tests


---

## 🚀 Core Capabilities

### Data Structures & Commands

<table>
<tr>
<td width="50%">

**Strings**
- `SET` / `GET` with millisecond expiry
- `INCR` for atomic counters
- `DEL`, `KEYS`, `TYPE` for management

**Lists** 
- `RPUSH`, `LPUSH` for queue/stack operations
- `LPOP` for removing elements
- `LRANGE` with positive/negative indexing
- `BLPOP` with timeout *(blocking I/O)*

**Streams**
- `XADD` with auto-generated IDs
- `XRANGE` for time-series queries
- `XREAD` with blocking reads

</td>
<td width="50%">

**Sorted Sets**
- `ZADD`, `ZRANGE` for leaderboards
- `ZRANK`, `ZSCORE` for lookups
- `ZCARD`, `ZREM` for management

**Geospatial**
- `GEOADD` for coordinate storage
- `GEOPOS` for position retrieval
- `GEOSEARCH` plus distance calculations

**Transactions**
- `MULTI` / `EXEC` / `DISCARD`
- Per-client command queuing
- Queued commands execute together on `EXEC`

</td>
</tr>
</table>

### Advanced Features

| Feature | Implementation | Technical Highlight |
|---------|---------------|---------------------|
| **Pub/Sub** | `SUBSCRIBE`, `PUBLISH`, `UNSUBSCRIBE` | Isolated subscriber mode with channel multiplexing |
| **Replication** | Master-Replica with `PSYNC` handshake | Asynchronous propagation + synchronous `WAIT` |
| **Persistence** | RDB file loading on startup | Binary format parsing with expiry restoration |
| **Authentication** | ACL system with `AUTH` command | SHA-256 password hashing |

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
│         │  Fine-Grained Locks │                     │           │
│         └─────────────────────┼─────────────────────┘           │
│                               ▼                                 │
│                 ┌─────────────────────────────┐                 │
│                 │   Shared Resources          │                 │
│                 ├─────────────────────────────┤                 │
│                 │ • kv_store_mutex            │                 │
│                 │ • replicas_mutex            │                 │
│                 │ • pubsub_mutex              │                 │
│                 │ • Condition Variables       │                 │
│                 └─────────────────────────────┘                 │
└─────────────────────────────────────────────────────────────────┘
```

**Key Design Decisions:**

1. **Thread-Per-Client**: Each TCP connection spawns a detached `std::thread` for natural isolation of client state (transactions, subscriptions, blocking operations)

2. **Fine-Grained Locking**: Separate mutexes for different resources instead of a single global lock, maximizing concurrency:
   - `kv_store_mutex` for key-value operations
   - `replicas_mutex` for replication state
   - `pubsub_mutex` for subscription management

3. **Condition Variables**: Used for efficient blocking operations:
   - `BLPOP`: Threads sleep until the list has elements
   - `WAIT`: Threads sleep until enough replicas acknowledge, or the timeout expires
   - `XREAD`: Threads sleep until stream entries arrive

### Master-Replica Replication Architecture

```
                         ┌──────────────────────┐
                         │       MASTER         │
                         │                      │
                         │  master_repl_id      │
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

1. **Handshake** (multi-step):
   ```
   Replica → Master: PING
   Replica → Master: REPLCONF listening-port <port>
   Replica → Master: REPLCONF capa psync2
   Replica → Master: PSYNC ? -1
   Master → Replica: FULLRESYNC <repl_id> <offset>
   Master → Replica: <RDB file bytes>
   ```

2. **Command Propagation**:
   - Master forwards all write commands (`SET`, `DEL`, etc.) to replicas
   - Commands are serialized in RESP format
   - Sent asynchronously so client latency is not affected

3. **Offset Tracking**:
   - Master tracks the global `master_repl_offset` (bytes propagated)
   - Each replica tracks `bytes_processed` (bytes applied)
   - Master sends `REPLCONF GETACK *` when `WAIT` is called to collect replica offsets

4. **Synchronous Replication** (`WAIT`):
   - Client blocks until N replicas acknowledge, or the timeout expires
   - Implemented using condition variables for efficiency

---

## 📊 Performance Characteristics

| Operation | Time Complexity | Locking |
|-----------|----------------|---------|
| `GET` / `SET` | O(1) | `kv_store_mutex` held per access |
| `LPUSH` / `RPUSH` | O(1) | `kv_store_mutex` |
| `LRANGE` | O(N) | `kv_store_mutex` |
| `ZADD` | O(log N) | `kv_store_mutex` |
| `XADD` | O(1) | `kv_store_mutex` |
| Replication propagation | O(R) per write (R = number of replicas) | Asynchronous, does not block the client |

**Scalability**: Each client runs on its own thread, and separate mutexes guard separate resources, so unrelated operations do not block each other. Client count is limited mainly by OS thread limits and memory. Heavily contended access to the key-value store serializes on `kv_store_mutex`.

---

## 🛠 Building & Running

### Prerequisites

```bash
# Required
- C++17 compiler (GCC 7+, Clang 5+, MSVC 2017+)
- CMake 3.10+
- POSIX-compliant OS (Linux, macOS, WSL)
```

### Quick Start

```bash
# 1. Clone repository
git clone https://github.com/mehta-aryan/redis-server-implementation.git
cd redis-server-implementation

# 2. Build
cmake -B build -S .
cmake --build build

# 3. Run as standalone master (from the repository root)
./your_program.sh

# 4. In another terminal, test with redis-cli
redis-cli -p 6379
127.0.0.1:6379> SET hello world
OK
127.0.0.1:6379> GET hello
"world"
```

### Advanced Usage

**Run as Replica:**
```bash
# Terminal 1: Start master on port 6379
./your_program.sh --port 6379

# Terminal 2: Start replica
./your_program.sh --port 6380 --replicaof localhost 6379

# Terminal 3: Test replication
redis-cli -p 6379
127.0.0.1:6379> SET replicated_key "this will sync"
OK

redis-cli -p 6380
127.0.0.1:6380> GET replicated_key
"this will sync"  # ✅ Replicated successfully
```

**With Persistence:**
```bash
./your_program.sh --dir /tmp/redis --dbfilename dump.rdb
# Server loads existing RDB file on startup
```

**Test Synchronous Replication:**
```bash
# With 2 replicas running
redis-cli -p 6379
127.0.0.1:6379> SET x 100
OK
127.0.0.1:6379> WAIT 2 5000  # Wait for 2 replicas, 5 sec timeout
(integer) 2  # Both replicas acknowledged ✅
```

---

## 📁 Project Structure

```
redis-server-implementation/
├── src/
│   ├── commands/              # Command handlers (modular design)
│   │   ├── cmd_strings.cpp    # SET, GET, INCR
│   │   ├── cmd_lists.cpp      # RPUSH, LPOP, BLPOP
│   │   ├── cmd_stream.cpp     # XADD, XRANGE, XREAD
│   │   ├── cmd_tx.cpp         # MULTI, EXEC, DISCARD
│   │   ├── cmd_replication.cpp # PSYNC, REPLCONF, WAIT
│   │   ├── cmd_pubsub.cpp     # SUBSCRIBE, PUBLISH
│   │   ├── cmd_zset.cpp       # ZADD, ZRANGE, ZSCORE
│   │   ├── cmd_geo.cpp        # GEOADD, GEOPOS, GEOSEARCH
│   │   ├── cmd_auth.cpp       # ACL, AUTH
│   │   └── dispatcher.cpp     # Command routing
│   │
│   ├── db/                    # Data layer
│   │   ├── database.cpp       # Core key-value store
│   │   ├── rdb_loader.cpp     # RDB binary format parser
│   │   └── structs/           # Data structure implementations
│   │       ├── redis_list.hpp
│   │       ├── redis_stream.hpp
│   │       ├── redis_string.hpp
│   │       └── redis_zset.hpp
│   │
│   ├── protocol/
│   │   └── parser.cpp         # RESP streaming parser
│   │
│   ├── server/
│   │   ├── server.cpp         # Accept loop, socket handling
│   │   └── client.cpp         # Per-client state management
│   │
│   ├── utils/
│   │   ├── geohash.cpp        # Geospatial encoding (52-bit geohash score)
│   │   └── sha256.cpp         # SHA-256 hashing
│   │
│   └── main.cpp               # Entry point, argument parsing
│
├── CMakeLists.txt             # Build configuration
└── README.md                  # This file
```

**Design Principles**:
- **Separation of Concerns**: Commands, protocol, storage, and networking are isolated
- **Single Responsibility**: Each `.cpp` file handles one domain
- **Extensibility**: New commands require only adding to `commands/` and updating the dispatcher

---

## 🎓 Key Learning Outcomes

This project demonstrates:

### Systems Programming
- Raw socket programming with `socket()`, `bind()`, `listen()`, `accept()`
- Manual buffer management and TCP stream handling
- POSIX threading with `pthread` (via `std::thread`)

### Distributed Systems
- **Replication protocols**: Handshake, sync, propagation, acknowledgment
- **Consistency trade-offs**: Asynchronous replication vs. acknowledgment-based `WAIT`, which narrows but does not eliminate the window for data loss
- **Offset tracking**: Comparing master and replica byte offsets to measure replication progress

### Concurrency & Parallelism
- Thread-per-client vs thread pool models (chose thread-per-client for simplicity)
- Fine-grained locking to minimize contention
- Proper use of `std::condition_variable` for blocking without CPU waste
- Deadlock avoidance through lock ordering

### Software Engineering
- Incremental development (90+ stages from basic PING to full replication)
- Modular architecture enabling independent testing
- Clean code with clear abstractions
- Version control with Git and a clear commit history

---

## 🏆 Implementation Milestones

This server was built through **90+ progressive stages**, each adding complexity:

| Stage | Feature | Technical Challenge |
|-------|---------|-------------------|
| 1-5 | TCP binding, PING/PONG | Socket programming basics |
| 6-15 | RESP parser, ECHO, SET/GET | Protocol implementation, string handling |
| 16-25 | Expiry, concurrent clients | Timers, multi-threading |
| 26-40 | Lists, blocking operations | Condition variables, deadlock prevention |
| 41-55 | Streams, Transactions | Complex data structures, command queuing |
| 56-70 | **Replication handshake** | State machines, binary protocol |
| 71-80 | **Command propagation, WAIT** | Replica acknowledgment, offset tracking |
| 81-90 | Pub/Sub, Auth, Geospatial | Advanced features, hashing |

Each stage required passing automated tests before proceeding, ensuring correctness at every step.

---

## 🔮 Future Enhancements

Potential extensions:

- **Redis Cluster**: Hash slots, slot migration, `CLUSTER` commands
- **AOF Persistence**: Append-only file for durability, background rewriting
- **Event-Driven I/O**: Migrate to `epoll` (Linux) or `kqueue` (BSD/macOS) for better scalability
- **Lock-Free Structures**: Use atomic operations for high-contention paths
- **Lua Scripting**: Embed Lua for server-side computation (`EVAL` / `EVALSHA`)
- **LZF Compression**: Support for LZF-compressed strings in RDB files
- **Monitoring**: Extended `INFO` metrics and a slow log

---

## 📞 Contact & Links

**Developer**: Aryan Mehta  
**Repository**: [github.com/mehta-aryan/redis-server-implementation](https://github.com/mehta-aryan/redis-server-implementation)  
**LinkedIn**: [Connect with me](https://linkedin.com/in/mehta-aryan)  

---

## 📄 License

MIT License - feel free to use this code for learning or as reference.

---

<div align="center">

**Built with passion for systems programming and distributed systems**

⭐ Star this repo if you find it useful! ⭐

[Report Bug](https://github.com/mehta-aryan/redis-server-implementation/issues) • [Request Feature](https://github.com/mehta-aryan/redis-server-implementation/issues) • [View Documentation](https://github.com/mehta-aryan/redis-server-implementation/wiki)

</div>
