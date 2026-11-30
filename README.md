# Custom In-Memory Key-Value Store (RESP-Lite + O(1) LRU & TTL)

A high-performance in-memory key-value database written in modern C++17, implementing $O(1)$ LRU caching, passive/active TTL expiration, RESP-Lite and line-based wire protocol parsing with stream framing, and a decoupled command execution pipeline.

---

## Architecture Overview

```
                                      +-------------------------+
                                      |   Client / AOF Replay   |
                                      +-------------------------+
                                                   |
                                                   v
+-----------------------+             +-------------------------+
|     TcpServer         | ----------> |  ClientBuffer (Framing) |
| (Async / Multi-client)|             | (Partial reads/Pipeline)|
+-----------------------+             +-------------------------+
                                                   |
                                                   v
                                      +-------------------------+
                                      |      CommandRouter      |
                                      |  execute(cmd) -> resp   |
                                      +-------------------------+
                                                   |
                                                   v
+---------------------------------------------------------------------------------------+
|                                    StorageEngine                                      |
|                                                                                       |
|   +------------------------------------+    +-------------------------------------+   |
|   |         std::unordered_map         |    |              std::list              |   |
|   |       key -> list::iterator        |    |   {key, val, optional<expires_at>}  |   |
|   +------------------------------------+    +-------------------------------------+   |
|                                                                                       |
|   - O(1) Lookup, Insertion, Deletion & Recency Promotion                              |
|   - Strict Memory Accounting: current_bytes tracked vs max_bytes                      |
|   - Tail Eviction on capacity overflow & single item rejection                        |
|   - Passive Expiration: now >= expires_at verified on GET / DEL / EXPIRE / TTL        |
|   - Active Expiration: Background thread waking every 100ms sampling cold tail keys   |
|   - Thread-safe concurrency control via std::mutex                                    |
+---------------------------------------------------------------------------------------+
```

---

## Phase 1: Core $O(1)$ Storage Engine (LRU + TTL)

### Data Structures
- **Recency List (`std::list<CacheEntry>`)**: Maintains entries in Most Recently Used (MRU, front) to Least Recently Used (LRU, tail) order.
- **Index Map (`std::unordered_map<std::string, std::list<CacheEntry>::iterator>`)**: Maps keys directly to list iterators for true $O(1)$ lookups, promotions (`std::list::splice`), updates, and deletions.

### Memory Management & Eviction
- **Byte Tracking**: `current_bytes` accurately tracks payload sizes (`key.size() + value.size()`).
- **Capacity Overflow**: When `current_bytes + new_entry_bytes > max_bytes`, items are evicted from the tail of the list ($O(1)$) until capacity is satisfied.
- **Overwrites**: Overwriting existing keys decrements old payload bytes prior to checking eviction needs and inserts the new entry at the MRU head.
- **Single Item Rejection**: If a single incoming item exceeds `max_bytes`, it is immediately rejected without modifying existing cache entries.

### TTL Expiration
- **Passive Expiration**: Checked during `GET`, `DEL`, `EXPIRE`, and `TTL`. If `steady_clock::now() >= expires_at`, the entry is immediately evicted and memory is reclaimed, returning a cache miss.
- **Active Expiration**: A dedicated background worker thread wakes every 100ms (configurable), inspects samples of cold keys from the LRU tail, and proactively purges expired entries to eliminate memory leaks on cold, unread keys.

---

## Phase 2: Wire Protocol & Command Dispatcher

### Framing & Buffer
- **`ClientBuffer`**: Maintains a per-client buffer (`std::string`) to handle:
  - **Packet Fragmentation**: Partial reads across multiple `recv()` calls without premature execution.
  - **Command Pipelining**: Batched commands sent in a single TCP packet are completely extracted and processed sequentially.
- **Supported Encodings**:
  1. **Line-Based Commands**: `COMMAND arg1 arg2 ...\r\n` with quoted string tokenization (e.g. `SET key "value with spaces"`).
  2. **RESP-Lite Arrays**: `*<count>\r\n$<len>\r\n<arg>\r\n...` compatible with standard Redis tools and clients.

### Standardized Response Formatting
- Status: `+OK\r\n`, `+PONG\r\n`
- Bulk String: `$len\r\n<value>\r\n`
- Null Bulk / Miss: `$-1\r\n`
- Integer: `:<integer>\r\n`
- Error: `-ERR <message>\r\n` (or `-OOM ...`)
- Array: `*<count>\r\n...`

### Decoupled Command Router
The pure function `CommandRouter::execute(const Command& cmd, StorageEngine& engine) -> Response` decouples network transport from business logic, making command execution identical for live TCP streams and persistent log/AOF replay.

Supported Commands:
- `SET key val [EX seconds]`
- `GET key`
- `DEL key [key ...]`
- `EXPIRE key seconds`
- `TTL key`
- `KEYS [pattern]`
- `INFO [section]`
- `PING [message]`

---

## Building and Testing

### Prerequisites
- C++17 compatible compiler (e.g. GCC 15 / Clang / MSVC)
- CMake 3.15+

### Build
```bash
cmake -G "MinGW Makefiles" -B build
cmake --build build
```

### Run Verification Test Suite
```bash
.\build\kvstore_tests.exe
```

Test coverage:
- Basic SET/GET and hit/miss semantics
- Overwrite memory accounting (expansion and contraction)
- Single-item size rejection exceeding `max_bytes`
- Strict LRU eviction order across capacity overflows
- Passive TTL expiry on `GET`, `EXPIRE`, and `DEL`
- Active TTL expiration via background worker thread
- Deterministic tail-sampling active expiration
- Multithreaded concurrency stress testing (race-condition free)
- Stream framing against byte-by-byte fragmented packets
- Stream framing with pipelined commands
- RESP-Lite multibulk parsing and fragmentation
- Quoted string and escape sequence parsing
- Syntax errors and edge cases
- Command router pure dispatch
- End-to-end TCP client/server integration test

---

## Starting the Server

```bash
.\build\kvstore_server.exe --port 6379 --max-memory 64MB --active-expiry-ms 100
```
