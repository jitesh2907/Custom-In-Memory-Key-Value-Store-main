# Custom In-Memory Key-Value Store

<p align="center">
  <a href="https://github.com/jitesh2907"><img src="https://img.shields.io/badge/Author-jitesh2907-blueviolet.svg?style=for-the-badge&logo=github" alt="Author" /></a>
  <img src="https://img.shields.io/badge/C%2B%2B-17-blue.svg?style=for-the-badge&logo=c%2B%2B" alt="C++17" />
  <img src="https://img.shields.io/badge/Protocol-RESP--Lite-red.svg?style=for-the-badge" alt="RESP" />
  <img src="https://img.shields.io/badge/Throughput-54k%2B%20ops%2Fsec-success.svg?style=for-the-badge" alt="Throughput" />
  <img src="https://img.shields.io/badge/p50%20Latency-48%20%C2%B5s-informational.svg?style=for-the-badge" alt="p50 Latency" />
  <img src="https://img.shields.io/badge/Tests-20%2F20%20Passed-brightgreen.svg?style=for-the-badge" alt="Tests" />
  <img src="https://img.shields.io/badge/License-MIT-green.svg?style=for-the-badge" alt="License" />
</p>

A high-performance in-memory key-value database written in modern C++17. Designed with $O(1)$ LRU capacity eviction, dual passive and active TTL expiration, strict stream framing over TCP, a bounded Thread Pool concurrent networking engine, append-only file (AOF) durability with atomic background compaction (`BGREWRITEAOF`), real-time observability counters, and a multi-threaded load-testing harness.

---

## Architecture

```
                                      +-------------------------+
                                      |   Client / AOF Replay   |
                                      +-------------------------+
                                                   |
                                                   v
+-----------------------+             +-------------------------+
|     TcpServer         | ----------> |  ClientBuffer (Framing) |
| (Bounded Thread Pool) |             | (Partial reads/Pipeline)|
+-----------------------+             +-------------------------+
                                                   |
                                                   v
                                      +-------------------------+
                                      |      CommandRouter      |
                                      |  execute(cmd) -> resp   |
                                      +-------------------------+
                                        /                     \
                      Mutating commands/                       \ Read / Query
                                      v                         v
                       +----------------------+      +-----------------------------------+
                       |      AofManager      |      |           StorageEngine           |
                       | (always/everysec/no) |      |   std::unordered_map + std::list  |
                       | BGREWRITEAOF atomic  |      |   O(1) LRU, Memory ceiling & TTL  |
                       +----------------------+      +-----------------------------------+
```

---

## Core Subsystems

### 1. Storage Engine (LRU Cache & TTL Engine)
- **Data Structures**:
  - `std::list<CacheEntry>` maintains entries ordered by access recency (Head = Most Recently Used, Tail = Least Recently Used).
  - `std::unordered_map<std::string, std::list<CacheEntry>::iterator>` maps keys directly to list iterators, enabling $O(1)$ lookup, promotion via `std::list::splice`, and deletion.
- **Strict Memory Accounting & Eviction**:
  - Payload memory (`key.size() + value.size()`) is tracked against a configurable ceiling (`max_bytes`).
  - When memory pressure is detected, entries are evicted from the tail ($O(1)$) until capacity fits.
  - Overwriting an existing key decrements old memory before allocating new memory.
  - Single items exceeding `max_bytes` are rejected immediately.
- **Dual Expiration Mechanics**:
  - **Passive Expiration**: Checked lazily on `GET`, `DEL`, `EXPIRE`, `EXPIREAT`, `PEXPIREAT`, and `TTL`/`PTTL`. Expired entries are deleted on the spot, reclaiming memory immediately.
  - **Active Expiration**: A dedicated background worker wakes every 100ms, samples cold keys from the tail of the list, and proactively purges expired entries to prevent memory leaks on cold keys.

---

### 2. Wire Protocol & Command Dispatcher
- **Stream Framing & Partial Read Buffer**:
  - Per-client `ClientBuffer` handles TCP packet fragmentation across multiple `recv()` calls without premature execution.
  - Supports pipelined commands sent within a single TCP packet.
- **Multi-Format Framing**:
  - **Line-Based Commands**: `COMMAND arg1 arg2 ...\r\n` supporting single and double quoted tokens with escape sequences.
  - **RESP-Lite Arrays**: `*N\r\n$len\r\n...` compatible with standard Redis clients and utilities.
- **Standardized Response Framing**:
  - Status: `+OK\r\n`, `+PONG\r\n`
  - Bulk String: `$len\r\n<val>\r\n`
  - Null Bulk (miss): `$-1\r\n`
  - Integer: `:<integer>\r\n`
  - Error: `-ERR <message>\r\n` or `-OOM ...`
  - Array: `*<count>\r\n...`
- **Decoupled Command Execution**:
  - `CommandRouter::execute(Command, StorageEngine, AofManager*, connected_clients) -> Response` separates socket I/O from execution logic, allowing identical execution for TCP clients, unit tests, and AOF replay.

---

### 3. Concurrent TCP Networking & Bounded Thread Pool
- **Socket Lifecycle**:
  - Non-blocking IPv4 TCP socket initialization (`socket` $\rightarrow$ `setsockopt(SO_REUSEADDR)` $\rightarrow$ `bind` $\rightarrow$ `listen` $\rightarrow$ non-blocking mode).
- **Bounded Thread Pool Architecture**:
  - Bounded thread-safe queue (`std::condition_variable`, `std::mutex`) managing worker threads.
  - Provides natural backpressure under extreme connection spikes (`-ERR server overloaded\r\n` if queue limit is reached).
- **Graceful Shutdown**:
  - Traps `SIGINT` / `SIGTERM` signals.
  - Stops accepting new connections, shuts down active client sockets to unblock pending `recv()` calls, flushes pending responses, and cleanly terminates worker threads.

---

### 4. Append-Only File (AOF) Persistence & Recovery
- **Write Path Interception**:
  - Intercepts mutating commands (`SET`, `DEL`, `EXPIRE`, `EXPIREAT`, `PEXPIREAT`) upon successful memory modification and writes them in RESP format to `appendonly.aof`.
- **Configurable Durability Policies**:
  | Policy | Mechanism | Durability Guarantee |
  | :--- | :--- | :--- |
  | `always` | `std::fflush()` + `fsync()` / `_commit()` on every write | Maximum durability; zero data loss |
  | `everysec` | Page cache write + background thread `fsync()` every 1s | High performance; at most 1 second lost |
  | `no` | Pure OS buffer flushing | Maximum throughput; OS-managed sync |
- **Startup Crash Recovery**:
  - On startup, `appendonly.aof` is opened, parsed, and replayed through `CommandRouter` with AOF logging temporarily disabled before binding the network socket.
  - Remaining TTLs and surviving keys restore with millisecond accuracy.
- **AOF Compaction (`BGREWRITEAOF`)**:
  - Iterates live in-memory keys, writes minimal `SET` and `PEXPIREAT` statements to a temporary file, and performs an atomic swap (`MoveFileEx` / `std::filesystem::rename`).

---

### 5. Telemetry, Observability & Benchmarking
- **Observability (`INFO` Command)**:
  Exposes real-time atomic telemetry metrics:
  - `total_commands_processed`
  - `keyspace_hits` and `keyspace_misses`
  - `hit_ratio`
  - `evicted_keys`
  - `expired_keys` (`expired_keys_passive` and `expired_keys_active`)
  - `connected_clients`
  - `used_memory_bytes` and `max_memory_bytes`
  - `aof_enabled`, `aof_sync_policy`, `aof_current_size`
- **Multi-Threaded Benchmark Harness (`kvstore_benchmark`)**:
  - Simulates 10–50 concurrent clients issuing 100,000+ operations with an 80/20 read-write distribution.
  - Accurately measures throughput, min/p50/p95/p99/max latencies, and verifies memory ceiling stability.

---

## Supported Commands

| Command | Arguments | Description | Response Format |
| :--- | :--- | :--- | :--- |
| `PING` | `[message]` | Tests connectivity | `+PONG\r\n` or `$len\r\nmsg\r\n` |
| `SET` | `key val [EX sec]` | Sets key-value pair with optional TTL | `+OK\r\n` or `-ERR OOM...` |
| `GET` | `key` | Retrieves value for key | `$len\r\nval\r\n` or `$-1\r\n` |
| `DEL` | `key [key ...]` | Deletes one or more keys | `:<deleted_count>\r\n` |
| `EXPIRE` | `key seconds` | Sets TTL in seconds | `:1\r\n` or `:0\r\n` |
| `EXPIREAT` | `key timestamp` | Sets expiration at unix epoch seconds | `:1\r\n` or `:0\r\n` |
| `PEXPIREAT` | `key timestamp_ms` | Sets expiration at unix epoch milliseconds | `:1\r\n` or `:0\r\n` |
| `TTL` | `key` | Returns remaining TTL in seconds | `:<sec>\r\n` (`-1` no TTL, `-2` missing) |
| `PTTL` | `key` | Returns remaining TTL in milliseconds | `:<ms>\r\n` (`-1` no TTL, `-2` missing) |
| `KEYS` | `[pattern]` | Lists matching keys | `*<count>\r\n...` |
| `INFO` | `[section]` | Returns server stats and telemetry | `$len\r\n<stats>\r\n` |
| `BGREWRITEAOF` | *none* | Triggers background AOF compaction | `+Background append only file rewriting started\r\n` |

---

## Build Instructions

### Prerequisites
- C++17 compatible compiler (e.g. GCC 15, Clang, or MSVC)
- CMake 3.15+

### Build
```bash
cmake -G "MinGW Makefiles" -B build
cmake --build build
```

This compiles three binaries in `build/`:
1. `kvstore_server.exe` — Standalone server
2. `kvstore_tests.exe` — Full unit and integration test suite
3. `kvstore_benchmark.exe` — High-throughput performance benchmark harness

---

## Verification Test Suite

Run the full verification test suite:
```bash
.\build\kvstore_tests.exe
```

### Verification Results (20 / 20 Passed)
```
=======================================================
 Running Custom Key-Value Store Verification Suite
=======================================================

--- 1. Storage Engine (LRU + TTL) ---
[RUNNING] test_basic_set_get... [PASSED]
[RUNNING] test_overwrites_and_memory_tracking... [PASSED]
[RUNNING] test_single_item_rejection... [PASSED]
[RUNNING] test_capacity_eviction_order_lru... [PASSED]
[RUNNING] test_passive_ttl_expiry... [PASSED]
[RUNNING] test_active_ttl_expiry_worker... [PASSED]
[RUNNING] test_active_ttl_expiry_manual_sampling... [PASSED]
[RUNNING] test_multithreaded_concurrency... [PASSED]

--- 2. Wire Protocol & Command Dispatcher ---
[RUNNING] test_protocol_partial_reads_and_fragmentation... [PASSED]
[RUNNING] test_protocol_pipelining... [PASSED]
[RUNNING] test_protocol_resp_multibulk_parsing... [PASSED]
[RUNNING] test_protocol_quoted_tokens_and_escapes... [PASSED]
[RUNNING] test_protocol_syntax_errors_and_edge_cases... [PASSED]
[RUNNING] test_command_router_dispatch... [PASSED]

--- 3. Concurrent TCP Networking & Thread Pool ---
[RUNNING] test_thread_pool_concurrency... [PASSED]
[RUNNING] test_concurrent_multi_client_tcp... [PASSED]

--- 4. AOF Persistence & Crash Recovery ---
[RUNNING] test_aof_append_and_durability_policies... [PASSED]
[RUNNING] test_aof_crash_recovery_and_ttl... [PASSED]
[RUNNING] test_aof_compaction_rewrite... [PASSED]

--- 5. Observability & Telemetry ---
[RUNNING] test_telemetry_and_info_command... [PASSED]

=======================================================
 Summary: 20 / 20 tests passed.
=======================================================
```

---

## Performance & Benchmark Results

Run benchmark with 20 concurrent clients issuing 100,000 mixed operations (80% GET, 20% SET) over a 5,000 key space:
```bash
# Terminal 1: Start server
.\build\kvstore_server.exe --port 6379 --max-memory 64MB --threads 4

# Terminal 2: Run benchmark
.\build\kvstore_benchmark.exe --port 6379 --clients 20 --requests 100000 --read-pct 80 --keyspace 5000
```

### Benchmark Metrics
| Metric | Result |
| :--- | :--- |
| **Completed Operations** | **100,000** |
| **Failed Operations** | **0** |
| **Throughput** | **53,932 ops/sec** |
| **p50 Latency** | **0.048 ms (48 µs)** |
| **p95 Latency** | **0.120 ms (120 µs)** |
| **p99 Latency** | **0.505 ms (505 µs)** |

### Memory Stability under Eviction Pressure
Under tight memory limits (`--max-memory 100KB` with 50,000 requests), memory usage remains strictly bounded (`102,372 bytes <= 102,400 bytes max`), correctly executing over 20,000 LRU evictions while maintaining >53,000 ops/sec throughput.

---

## Server CLI Options

```bash
.\build\kvstore_server.exe [OPTIONS]
  --port <port>                 TCP port to listen on (default: 6379)
  --host <ip>                   IP address to bind to (default: 127.0.0.1)
  --max-memory <bytes|KB|MB|GB> Maximum memory limit for LRU cache (default: 64MB)
  --active-expiry-ms <ms>       Active expiration thread wake interval (default: 100ms)
  --threads <count>             Worker threads in network Thread Pool (default: 4)
  --aof <0|1>                   Enable Append-Only File persistence (default: 1)
  --aof-file <path>             AOF file path (default: appendonly.aof)
  --aof-policy <always|everysec|no> Durability fsync policy (default: everysec)
```

---

## 👥 Author & Contributors

<div align="center">

| [<img src="https://github.com/jitesh2907.png" width="100px;" alt="jitesh2907"/><br /><sub><b>jitesh2907</b></sub>](https://github.com/jitesh2907)<br />🚀 Creator & Lead Maintainer |
| :---: |

**GitHub Profile**: [@jitesh2907](https://github.com/jitesh2907)  
**Project Repository**: [Custom-In-Memory-Key-Value-Store-main](https://github.com/jitesh2907/Custom-In-Memory-Key-Value-Store-main)  
**Contributors Graph**: [Insights & Analytics](https://github.com/jitesh2907/Custom-In-Memory-Key-Value-Store-main/graphs/contributors)

</div>

---

## 📄 License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
