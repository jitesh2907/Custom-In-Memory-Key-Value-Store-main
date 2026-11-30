# Custom In-Memory Key-Value Store (RESP-Lite + O(1) LRU & TTL)

A high-performance in-memory key-value database written in modern C++17, implementing $O(1)$ LRU caching, passive/active TTL expiration, RESP-Lite and line-based wire protocol parsing with stream framing, a bounded Thread Pool concurrent networking layer, Append-Only File (AOF) persistence with crash recovery and atomic background compaction (`BGREWRITEAOF`), telemetry/observability counters, and a multi-threaded benchmark harness.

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

## Key Features by Phase

### Phase 1: Core $O(1)$ Storage Engine (LRU + TTL)
- **Data Structures**:
  - `std::list<CacheEntry>` maintains entries from Most Recently Used (MRU, front) to Least Recently Used (LRU, tail).
  - `std::unordered_map<std::string, std::list<CacheEntry>::iterator>` maps keys directly to list iterators for true $O(1)$ lookup, promotion, update, and removal.
- **Strict Memory Management**:
  - `current_bytes` tracks exact memory usage against `max_bytes`.
  - On `SET`, if `current_bytes + new_entry_bytes > max_bytes`, items are evicted from the tail of the list until capacity is satisfied.
  - Overwriting an existing key decrements old memory before assessing eviction requirements.
  - Single items exceeding `max_bytes` are rejected immediately with no side effects.
- **TTL Expiration**:
  - **Passive Expiration**: Checked on `GET`, `DEL`, `EXPIRE`, `EXPIREAT`, `PEXPIREAT`, and `TTL`/`PTTL`. Expired keys are deleted immediately on access, returning a cache miss.
  - **Active Expiration**: Background worker thread wakes every 100ms, samples up to $N$ cold keys from the tail, and purges expired entries to eliminate memory leaks.

### Phase 2: Wire Protocol & Command Dispatcher
- **Framing & Stream Parsing**:
  - Per-client `ClientBuffer` handles TCP packet fragmentation (partial reads) and command pipelining.
  - Supports both **line-based framing** (`COMMAND arg1 arg2 ...\r\n`) with quoted strings / escapes and **RESP-Lite multibulk arrays** (`*N\r\n$len\r\n...`).
- **Standardized Response Codes**:
  - Status: `+OK\r\n`, `+PONG\r\n`
  - Bulk String: `$len\r\n<value>\r\n`
  - Null Bulk (miss): `$-1\r\n`
  - Integer: `:<integer>\r\n`
  - Error: `-ERR <message>\r\n` (or `-OOM ...`)
  - Array: `*<count>\r\n...`
- **Decoupled Command Execution**:
  - Pure function `CommandRouter::execute(Command, StorageEngine, AofManager*, connected_clients) -> Response` decouples raw socket I/O from execution, ensuring TCP clients, unit tests, and AOF replay share the exact same code path.

### Phase 3: Concurrent TCP Networking Layer
- **Socket Lifecycle**:
  - Non-blocking IPv4 TCP socket initialization (`socket` $\rightarrow$ `setsockopt(SO_REUSEADDR)` $\rightarrow$ `bind` $\rightarrow$ `listen` $\rightarrow$ `set_nonblocking`).
- **Option A — Bounded Thread Pool**:
  - High-throughput Thread Pool with bounded queue (`std::condition_variable`, `std::mutex`) managing worker threads.
  - Accept loop pushes client sockets into the thread pool, providing backpressure under extreme concurrency.
- **Graceful Shutdown**:
  - Traps `SIGINT` / `SIGTERM` to stop accepting connections, shuts down active client sockets, flushes pending data, joins worker threads, and exits cleanly.

### Phase 4: Append-Only File (AOF) Persistence & Recovery
- **Write Path Interception**:
  - Intercepts state-mutating commands (`SET`, `DEL`, `EXPIRE`, `EXPIREAT`, `PEXPIREAT`) upon successful memory mutation and serializes them in standard RESP format to `appendonly.aof`.
- **Durability Policies**:
  - `always`: Calls `fflush()` + `fsync()` (or Windows `_commit()`) after every mutating command.
  - `everysec`: Buffers writes in OS page cache (`fflush`) and triggers background `fsync()` once per second.
  - `no`: Pure OS page cache flushing.
- **Startup Recovery**:
  - Before binding the TCP socket on boot, opens `appendonly.aof`, parses commands sequentially using `ClientBuffer`, and replays them through `CommandRouter` with AOF logging disabled.
  - Surviving keys and remaining TTLs are restored accurately.
- **AOF Compaction (`BGREWRITEAOF`)**:
  - Iterates live, non-expired keys in memory and writes minimal `SET` (+ `PEXPIREAT`) statements to a temporary file (`appendonly.aof.temp`), followed by an atomic file replacement (`std::filesystem::rename` / `MoveFileEx`).

### Phase 5: Telemetry, Observability & Benchmarking
- **Observability (`INFO` Command)**:
  - Exposes atomic telemetry counters:
    - `total_commands` / `total_commands_processed`
    - `keyspace_hits` and `keyspace_misses`
    - `hit_ratio`
    - `evicted_keys`
    - `expired_keys` (`expired_keys_passive` and `expired_keys_active`)
    - `connected_clients`
    - `used_memory_bytes` and `max_memory_bytes`
    - `aof_enabled`, `aof_sync_policy`, `aof_current_size`
- **Multi-Threaded Benchmark Harness (`kvstore_benchmark`)**:
  - Simulates 10–50 concurrent clients issuing 100k+ mixed operations (80/20 read/write ratio).
  - Measures throughput (ops/sec), min/p50/p95/p99/max round-trip latencies, and verifies memory ceiling stability under heavy eviction pressure.

---

## Build Instructions

### Prerequisites
- C++17 compatible compiler (e.g. GCC 15 / Clang / MSVC)
- CMake 3.15+

### Build Targets
```bash
cmake -G "MinGW Makefiles" -B build
cmake --build build
```

This compiles three binaries in `build/`:
1. `kvstore_server.exe` — Main server binary
2. `kvstore_tests.exe` — Unit and integration test suite
3. `kvstore_benchmark.exe` — Multi-threaded performance harness

---

## Verification Test Suite

Run the full verification test suite:
```bash
.\build\kvstore_tests.exe
```

### Test Suite Output
```
=======================================================
 Running Custom Key-Value Store Verification Suite
=======================================================

--- Phase 1: Core O(1) Storage Engine (LRU + TTL) ---
[RUNNING] test_basic_set_get... [PASSED]
[RUNNING] test_overwrites_and_memory_tracking... [PASSED]
[RUNNING] test_single_item_rejection... [PASSED]
[RUNNING] test_capacity_eviction_order_lru... [PASSED]
[RUNNING] test_passive_ttl_expiry... [PASSED]
[RUNNING] test_active_ttl_expiry_worker... [PASSED]
[RUNNING] test_active_ttl_expiry_manual_sampling... [PASSED]
[RUNNING] test_multithreaded_concurrency... [PASSED]

--- Phase 2: Wire Protocol & Command Dispatcher ---
[RUNNING] test_protocol_partial_reads_and_fragmentation... [PASSED]
[RUNNING] test_protocol_pipelining... [PASSED]
[RUNNING] test_protocol_resp_multibulk_parsing... [PASSED]
[RUNNING] test_protocol_quoted_tokens_and_escapes... [PASSED]
[RUNNING] test_protocol_syntax_errors_and_edge_cases... [PASSED]
[RUNNING] test_command_router_dispatch... [PASSED]

--- Phase 3: Concurrent TCP Networking & Thread Pool ---
[RUNNING] test_thread_pool_concurrency... [PASSED]
[RUNNING] test_concurrent_multi_client_tcp... [PASSED]

--- Phase 4: AOF Persistence & Crash Recovery ---
[RUNNING] test_aof_append_and_durability_policies... [PASSED]
[RUNNING] test_aof_crash_recovery_and_ttl... [PASSED]
[RUNNING] test_aof_compaction_rewrite... [PASSED]

--- Phase 5: Observability & Telemetry ---
[RUNNING] test_telemetry_and_info_command... [PASSED]

=======================================================
 Summary: 20 / 20 tests passed.
=======================================================
```

---

## Performance & Benchmark Results

Run benchmark with 20 concurrent clients executing 100,000 mixed requests (80% GET, 20% SET) over a 5,000 key space:
```bash
# Terminal 1: Start server
.\build\kvstore_server.exe --port 6379 --max-memory 64MB --threads 4

# Terminal 2: Run benchmark
.\build\kvstore_benchmark.exe --port 6379 --clients 20 --requests 100000 --read-pct 80 --keyspace 5000
```

### Benchmark Summary
- **Throughput**: **~54,000 operations/sec**
- **p50 Latency**: **0.048 ms (48 µs)**
- **p95 Latency**: **0.120 ms (120 µs)**
- **p99 Latency**: **0.505 ms (505 µs)**
- **Failed Operations**: **0**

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
