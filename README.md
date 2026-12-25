# Redis-Compatible Server in C++17

A multithreaded in-memory data store that speaks the Redis protocol (RESP), built from scratch on POSIX sockets and the C++ standard library. `redis-cli` connects to it directly.

![C++17](https://img.shields.io/badge/C%2B%2B-17-00599C?logo=cplusplus&logoColor=white)
![CMake](https://img.shields.io/badge/CMake-3.13%2B-064F8C?logo=cmake&logoColor=white)
![Dependencies](https://img.shields.io/badge/third--party%20dependencies-none-success)
![License](https://img.shields.io/badge/license-MIT-green)

**46 commands · AOF persistence · optimistic transactions · primary-replica replication · blocking operations**

## Highlights

- **Crash recovery:** an append-only file rewrites time-dependent and blocking commands so they replay safely, and truncates a damaged tail on startup.
- **Transactions:** `MULTI`/`EXEC` with `WATCH` optimistic locking. No other client's write can land between the conflict check and the end of the transaction.
- **Replication:** `PSYNC` handshake, write propagation to multiple replicas, and `WAIT` backed by offset acknowledgments.
- **Blocking commands:** `BLPOP` and `XREAD BLOCK` sleep on condition variables instead of polling for data.
- **Redis compatibility:** geohash scores are identical to Redis's, and `redis-server` can load the AOF this server writes (both checked against Redis 7.0).
- **Built from first principles:** hand-written RESP parser, geohash encoding, SHA-256, and RDB reader.

## Demo

```text
127.0.0.1:6379> SETBIT active:today 42 1
(integer) 0
127.0.0.1:6379> BITCOUNT active:today
(integer) 1
127.0.0.1:6379> ZADD leaderboard 250 bob 100 alice
(integer) 2
127.0.0.1:6379> ZRANGE leaderboard 0 -1
1) "alice"
2) "bob"
127.0.0.1:6379> GEOADD cities 77.2090 28.6139 delhi 72.8777 19.0760 mumbai
(integer) 2
127.0.0.1:6379> GEODIST cities delhi mumbai km
"1148.4188"
```

Optimistic locking across two clients:

```text
Client A                         Client B
--------                         --------
WATCH balance
MULTI
SET balance 0
                                 SET balance 50
EXEC
(nil)   <- aborted: balance changed after WATCH
```

## Quick start

**Requirements:** a C++17 compiler, CMake 3.13+, a POSIX system (Linux, macOS or WSL), and `redis-cli`.

```bash
git clone https://github.com/mehta-aryan/redis-server-implementation.git
cd redis-server-implementation
cmake -B build -S .
cmake --build build
./build/redis
```

Then, in another terminal:

```bash
redis-cli -p 6379
```

| Option | Default | Description |
|---|---|---|
| `--port <n>` | `6379` | Listening port |
| `--dir <path>` | Current directory | Data directory |
| `--dbfilename <name>` | `dump.rdb` | RDB file loaded at startup when AOF is off |
| `--appendonly <yes\|no>` | `no` | Enable AOF persistence |
| `--appenddirname <name>` | `appendonlydir` | AOF directory inside `--dir` |
| `--appendfilename <name>` | `appendonly.aof` | Base name of the AOF files |
| `--appendfsync <mode>` | `everysec` | `always` syncs after every write; other values leave flushing to the OS |
| `--replicaof "<host> <port>"` | None | Run as a replica |

## Supported commands

| Category | Commands |
|---|---|
| Server | `PING`, `ECHO`, `INFO` (replication fields), `CONFIG GET` |
| Strings | `SET` (`EX`, `PX`, `PXAT`, `NX`), `GET`, `INCR`, `STRLEN` |
| Bitmaps | `SETBIT`, `GETBIT`, `BITCOUNT` (byte ranges), `BITOP` (`AND`, `OR`) |
| Keys | `TYPE`, `KEYS *` |
| Lists | `LPUSH`, `RPUSH`, `LPOP` (with count), `LLEN`, `LRANGE`, `BLPOP` (single key) |
| Sorted sets | `ZADD`, `ZREM`, `ZRANGE`, `ZRANK`, `ZSCORE`, `ZCARD` |
| Geospatial | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (`FROMLONLAT ... BYRADIUS`) |
| Streams | `XADD` (explicit, partial and auto IDs), `XRANGE`, `XREAD` (multiple streams, `BLOCK`, `$`) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |
| Authentication | `AUTH`, `ACL WHOAMI`, `ACL GETUSER`, `ACL SETUSER` (password rules) |

## Architecture

```mermaid
flowchart LR
    C["Clients"] -->|"RESP over TCP"| P["Thread per client<br/>RESP parser"]
    P --> D["Dispatcher<br/>auth, subscribe mode, MULTI"]
    D --> H["Command handler"]
    H <--> DB[("In-memory<br/>keyspace")]
    H -->|"successful write"| V["Update WATCH<br/>versions"]
    V --> A["Append to AOF"]
    A --> R["Propagate to<br/>replicas"]
```

The parser consumes only complete commands, so requests split across TCP packets and pipelined requests are both handled. With AOF enabled, a write is logged before its reply is sent.

```text
src/
├── commands/    # Dispatcher and one handler per command family
├── db/          # Shared state, value types, AOF writer, RDB loader
├── protocol/    # RESP parser
├── server/      # Accept loop, client loop, AOF replay, replica link
├── utils/       # Geohash, SHA-256, helpers
└── main.cpp     # Argument parsing and startup
```

## Engineering details

### Transactions and optimistic locking

- Every write bumps a per-key version. `WATCH` records that version and whether the key exists, so `EXEC` also detects a watched key that expired.
- `EXEC` holds the transaction mutex across the conflict check and all queued commands.
- Inside a transaction, `BLPOP` and `XREAD` never block, so one client cannot stall all writers.

### Persistence

The AOF uses Redis 7's multi-part layout (a manifest plus an incremental file). Commands whose replay could differ from the original execution are rewritten:

| Client sends | AOF stores | Reason |
|---|---|---|
| `SET k v EX 60` | `SET k v PXAT <timestamp>` | The TTL must not restart on recovery |
| `XADD s * f v` | `XADD s <generated-id> f v` | Stream IDs must be preserved |
| `BLPOP q 0` | `LPOP q` | Replay must never block |

On startup, the log is replayed through the normal command pipeline. The first incomplete or malformed record, and everything after it, is truncated.

```bash
./build/redis --dir ./data --appendonly yes --appendfsync always
redis-cli SET user alice
# Stop the server, then start it again with the same options
redis-cli GET user    # "alice"
```

With AOF off, the server can load string keys and their expiry times from an RDB file.

### Replication

```mermaid
sequenceDiagram
    participant R as Replica
    participant P as Primary
    R->>P: PING
    R->>P: REPLCONF listening-port, capa
    R->>P: PSYNC ? -1
    P->>R: FULLRESYNC and empty RDB
    P->>R: Stream of write commands
    P->>R: REPLCONF GETACK *
    R->>P: REPLCONF ACK offset
```

Propagation is asynchronous. `WAIT <numreplicas> <timeout-ms>` requests acknowledgments and blocks until enough replicas reach the target offset or the timeout expires.

```bash
./build/redis --port 6379
./build/redis --port 6380 --replicaof "localhost 6379"    # second terminal

redis-cli -p 6379 SET x 100
redis-cli -p 6379 WAIT 1 1000    # (integer) 1
redis-cli -p 6380 GET x          # "100"
```

### Concurrency

| Mutex | Protects |
|---|---|
| `tx_mutex` | Write ordering, `WATCH` versions, transaction execution |
| `kv_mutex` | Keyspace and blocked-client queues |
| `pubsub_mutex` | Channel subscriptions |
| `acl_mutex` | Users and password hashes |
| `replication_mutex` | Replica list and acknowledged offsets |

- **Lock order:** `tx_mutex` before `kv_mutex`. Writes take both; reads need only `kv_mutex`.
- **Blocking:** each waiting request has its own `condition_variable` and releases its locks while asleep. `BLPOP` checks that its socket is still open before popping, so a disconnected client does not consume an element.
- **Lifetimes:** connections are `shared_ptr<Client>` objects. The replica list and blocked-client queues hold `weak_ptr`s, so they never keep a finished connection alive.

### Data structures

| Type | Representation | Key costs |
|---|---|---|
| Keyspace | `std::unordered_map` | O(1) average lookup |
| String / bitmap | `std::string` | O(1) `GETBIT`, amortized O(1) `SETBIT` |
| List | `std::deque` | O(1) push and pop at either end |
| Sorted set | `std::unordered_map` + `std::set` | O(log N) `ZADD`, O(1) average `ZSCORE`, O(N) `ZRANK` |
| Stream | `std::vector` | Amortized O(1) append, O(N) range read |
| Geospatial | Sorted set scored by 52-bit geohash | O(N) `GEOSEARCH` with haversine filtering |

## Scope and known limitations

This is a learning-focused implementation, not a production replacement for Redis.

**Persistence**
- No AOF rewrite or compaction. Transaction boundaries are not logged, so a crash during `EXEC` can leave a partial transaction.
- A key modified by `INCR` or `SETBIT` that expires before AOF replay can reappear without its TTL.
- RDB loading supports only strings. Other value types or compressed strings can corrupt the load or stop startup.

**Replication**
- Full sync sends an empty RDB, so replicas receive only writes made after they connect.
- Commands are forwarded as received: generated stream IDs can differ, relative TTLs restart on arrival, and `BLPOP` can stall the replication stream.
- Replicas accept client writes and cannot authenticate to a password-protected primary.
- `WAIT` can over-report acknowledgments after repeated calls.

**Server**
- One thread per client and a serialized write path limit scalability.
- Other clients can read intermediate state while a transaction executes.
- One `XADD` wakes only one client blocked on that stream.
- Expiry is lazy; `DEL`, `EXPIRE` and `TTL` are not implemented.
- Only RESP array requests are accepted, with no request size limits.
- No TLS or per-command permissions. Passwords use unsalted SHA-256, users are not persisted, and any authenticated user can modify them.

## License

MIT. See [LICENSE](LICENSE).
