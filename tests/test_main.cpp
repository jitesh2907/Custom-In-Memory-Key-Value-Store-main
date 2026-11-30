#include "storage_engine.h"
#include "protocol.h"
#include "command_router.h"
#include "tcp_server.h"
#include "thread_pool.h"
#include "aof.h"

#include <iostream>
#include <cassert>
#include <chrono>
#include <thread>
#include <vector>
#include <string>
#include <sstream>
#include <filesystem>
#include <atomic>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#endif

// Simple test framework macros
static int g_tests_run = 0;
static int g_tests_passed = 0;

#define TEST_ASSERT(cond, msg) \
    do { \
        if (!(cond)) { \
            std::cerr << "  FAILED: " << msg << " (" << __FILE__ << ":" << __LINE__ << ")" << std::endl; \
            return false; \
        } \
    } while(0)

#define RUN_TEST(test_fn) \
    do { \
        g_tests_run++; \
        std::cout << "[RUNNING] " << #test_fn << "..." << std::flush; \
        if (test_fn()) { \
            g_tests_passed++; \
            std::cout << " [PASSED]" << std::endl; \
        } else { \
            std::cout << " [FAILED]" << std::endl; \
        } \
    } while(0)

// =========================================================================
// PHASE 1 UNIT TESTS: Core O(1) Storage Engine (LRU + TTL)
// =========================================================================

bool test_basic_set_get() {
    kvstore::StorageEngine engine(1024, false);

    TEST_ASSERT(engine.set("foo", "bar"), "SET foo bar failed");
    auto val = engine.get("foo");
    TEST_ASSERT(val.has_value() && *val == "bar", "GET foo should return 'bar'");

    auto missing = engine.get("nonexistent");
    TEST_ASSERT(!missing.has_value(), "GET nonexistent should return nullopt");

    return true;
}

bool test_overwrites_and_memory_tracking() {
    kvstore::StorageEngine engine(100, false);

    TEST_ASSERT(engine.set("k1", "val1"), "SET k1 val1 failed");
    TEST_ASSERT(engine.get_current_bytes() == 6, "Memory should be 6 bytes");

    TEST_ASSERT(engine.set("k1", "val1_extended"), "Overwrite SET k1 failed");
    TEST_ASSERT(engine.get_current_bytes() == 15, "Memory should be 15 bytes after expansion");
    auto val1 = engine.get("k1");
    TEST_ASSERT(val1.has_value() && *val1 == "val1_extended", "GET k1 should return updated value");

    TEST_ASSERT(engine.set("k1", "v"), "Overwrite SET k1 with smaller value failed");
    TEST_ASSERT(engine.get_current_bytes() == 3, "Memory should shrink to 3 bytes");

    TEST_ASSERT(engine.del("k1"), "DEL k1 should return true");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory should be 0 after delete");
    TEST_ASSERT(!engine.get("k1").has_value(), "GET k1 after DEL should return nullopt");

    return true;
}

bool test_single_item_rejection() {
    kvstore::StorageEngine engine(10, false);

    bool result = engine.set("key1", "val1234");
    TEST_ASSERT(!result, "Item larger than max_bytes must be rejected");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must remain 0 after rejection");
    TEST_ASSERT(!engine.get("key1").has_value(), "Rejected item must not exist in cache");

    TEST_ASSERT(engine.set("key1", "val123"), "Item fitting max_bytes exactly should succeed");
    TEST_ASSERT(engine.get_current_bytes() == 10, "Memory should be 10 bytes");

    return true;
}

bool test_capacity_eviction_order_lru() {
    kvstore::StorageEngine engine(12, false);

    TEST_ASSERT(engine.set("k1", "v1"), "Insert k1");
    TEST_ASSERT(engine.set("k2", "v2"), "Insert k2");
    TEST_ASSERT(engine.set("k3", "v3"), "Insert k3");
    TEST_ASSERT(engine.get_current_bytes() == 12, "Should have 12 bytes");

    // Access k1 -> moves k1 to MRU. Tail is now k2
    auto v1 = engine.get("k1");
    TEST_ASSERT(v1.has_value() && *v1 == "v1", "GET k1 should return v1");

    // Insert k4 -> evicts k2
    TEST_ASSERT(engine.set("k4", "v4"), "Insert k4");
    TEST_ASSERT(!engine.get("k2").has_value(), "k2 evicted");
    TEST_ASSERT(engine.get("k1").has_value(), "k1 preserved");
    TEST_ASSERT(engine.get("k3").has_value(), "k3 preserved");
    TEST_ASSERT(engine.get("k4").has_value(), "k4 present");

    // Access k3 -> tail is k1. Insert k5 -> evicts k1
    engine.get("k3");
    TEST_ASSERT(engine.set("k5", "v5"), "Insert k5");
    TEST_ASSERT(!engine.get("k1").has_value(), "k1 evicted");
    TEST_ASSERT(engine.get("k3").has_value(), "k3 preserved");
    TEST_ASSERT(engine.get("k4").has_value(), "k4 preserved");
    TEST_ASSERT(engine.get("k5").has_value(), "k5 present");

    return true;
}

bool test_passive_ttl_expiry() {
    kvstore::StorageEngine engine(1024, false);

    TEST_ASSERT(engine.set("temp", "val", 1), "SET temp with TTL 1s");
    TEST_ASSERT(engine.ttl("temp") >= 0, "TTL should be >= 0 immediately");
    TEST_ASSERT(engine.get("temp").has_value(), "GET temp should hit immediately");

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    auto val = engine.get("temp");
    TEST_ASSERT(!val.has_value(), "GET temp after expiry must return nullopt");
    TEST_ASSERT(engine.ttl("temp") == -2, "TTL temp after expiry must be -2");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must be freed after passive expiration");

    return true;
}

bool test_active_ttl_expiry_worker() {
    kvstore::StorageEngine engine(1024, true, std::chrono::milliseconds(50), 20);

    for (int i = 0; i < 5; ++i) {
        std::string k = "cold_key_" + std::to_string(i);
        engine.set(k, "data", 1);
    }

    TEST_ASSERT(engine.size() == 5, "Should have 5 keys initially");

    std::this_thread::sleep_for(std::chrono::milliseconds(1300));

    auto stats = engine.get_stats();
    TEST_ASSERT(stats.expired_active >= 5, "Background active worker should have purged all 5 expired keys");
    TEST_ASSERT(engine.size() == 0, "Cache size should be 0 after active purge");

    return true;
}

bool test_active_ttl_expiry_manual_sampling() {
    kvstore::StorageEngine engine(1024, false);

    engine.set("exp1", "v1", 1);
    engine.set("exp2", "v2", 1);
    engine.set("exp3", "v3", 1);
    engine.set("exp4", "v4", 1);
    engine.set("perm1", "p1");
    engine.set("perm2", "p2");

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    size_t purged = engine.purge_expired(10);
    TEST_ASSERT(purged == 4, "Should have purged exactly 4 expired keys");
    TEST_ASSERT(engine.size() == 2, "Only 2 persistent keys should remain");
    TEST_ASSERT(engine.get("perm1").has_value(), "perm1 should remain");
    TEST_ASSERT(engine.get("perm2").has_value(), "perm2 should remain");

    return true;
}

bool test_multithreaded_concurrency() {
    kvstore::StorageEngine engine(10000, true, std::chrono::milliseconds(50), 10);

    const int num_threads = 8;
    const int ops_per_thread = 300;
    std::vector<std::thread> threads;

    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&engine, t, ops_per_thread]() {
            for (int i = 0; i < ops_per_thread; ++i) {
                std::string k = "key_" + std::to_string((t * ops_per_thread + i) % 100);
                std::string v = "val_" + std::to_string(i);

                if (i % 4 == 0) engine.set(k, v);
                else if (i % 4 == 1) engine.get(k);
                else if (i % 4 == 2) engine.set(k, v, 1);
                else engine.del(k);
            }
        });
    }

    for (auto& th : threads) {
        th.join();
    }

    TEST_ASSERT(engine.get_current_bytes() <= engine.get_max_bytes(), "Memory limit respected under heavy concurrency");
    return true;
}

// =========================================================================
// PHASE 2 UNIT TESTS: Wire Protocol & Command Dispatcher
// =========================================================================

bool test_protocol_partial_reads_and_fragmentation() {
    kvstore::ClientBuffer buf;

    buf.append("S");
    TEST_ASSERT(buf.parse_next_commands().empty(), "Incomplete command should return empty");

    buf.append("ET my");
    TEST_ASSERT(buf.parse_next_commands().empty(), "Still incomplete command");

    buf.append("key myval");
    TEST_ASSERT(buf.parse_next_commands().empty(), "Still missing CRLF");

    buf.append("ue\r\n");
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1, "Should parse 1 command");
    TEST_ASSERT(res[0].command->name == "SET", "Cmd SET");
    TEST_ASSERT(res[0].command->args[0] == "mykey", "Arg mykey");
    TEST_ASSERT(res[0].command->args[1] == "myvalue", "Arg myvalue");

    return true;
}

bool test_protocol_pipelining() {
    kvstore::ClientBuffer buf;

    std::string pipeline = "PING\r\nSET k1 v1\r\nGET k1\r\n";
    buf.append(pipeline);

    auto results = buf.parse_next_commands();
    TEST_ASSERT(results.size() == 3, "Pipelined buffer should produce 3 commands");
    TEST_ASSERT(results[0].command->name == "PING", "Cmd 0 is PING");
    TEST_ASSERT(results[1].command->name == "SET", "Cmd 1 is SET");
    TEST_ASSERT(results[2].command->name == "GET", "Cmd 2 is GET");

    return true;
}

bool test_protocol_resp_multibulk_parsing() {
    kvstore::ClientBuffer buf;

    std::string resp = "*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n";
    buf.append(resp.substr(0, 15));
    TEST_ASSERT(buf.parse_next_commands().empty(), "Partial RESP array must not parse");

    buf.append(resp.substr(15));
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1, "Complete RESP array should parse");
    TEST_ASSERT(res[0].command->name == "SET", "Command SET");
    TEST_ASSERT(res[0].command->args[0] == "mykey", "Arg mykey");
    TEST_ASSERT(res[0].command->args[1] == "myvalue", "Arg myvalue");

    return true;
}

bool test_protocol_quoted_tokens_and_escapes() {
    kvstore::ClientBuffer buf;

    buf.append("SET \"greeting message\" \"hello \\\"world\\\" test\" EX 60\r\n");
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1, "Should parse quoted tokens");
    TEST_ASSERT(res[0].command->args[0] == "greeting message", "Preserves spaces");
    TEST_ASSERT(res[0].command->args[1] == "hello \"world\" test", "Unescapes quotes");

    return true;
}

bool test_protocol_syntax_errors_and_edge_cases() {
    kvstore::ClientBuffer buf;

    buf.append("SET mykey \"unclosed value\r\n");
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1 && res[0].status == kvstore::ParseStatus::SYNTAX_ERROR, "SYNTAX_ERROR on unclosed quote");

    buf.append("\r\n\r\nPING\r\n\r\n");
    auto res2 = buf.parse_next_commands();
    TEST_ASSERT(res2.size() == 1 && res2[0].command->name == "PING", "Empty lines ignored");

    return true;
}

bool test_command_router_dispatch() {
    kvstore::StorageEngine engine(1024, false);

    auto resp = kvstore::CommandRouter::execute({"PING", {}}, engine);
    TEST_ASSERT(resp.serialize() == "+PONG\r\n", "PING returns +PONG\\r\\n");

    resp = kvstore::CommandRouter::execute({"SET", {"key1", "val1"}}, engine);
    TEST_ASSERT(resp.serialize() == "+OK\r\n", "SET returns +OK\\r\\n");

    resp = kvstore::CommandRouter::execute({"GET", {"key1"}}, engine);
    TEST_ASSERT(resp.serialize() == "$4\r\nval1\r\n", "GET returns $4\\r\\nval1\\r\\n");

    resp = kvstore::CommandRouter::execute({"DEL", {"key1"}}, engine);
    TEST_ASSERT(resp.serialize() == ":1\r\n", "DEL returns :1\\r\\n");

    return true;
}

// =========================================================================
// PHASE 3 UNIT TESTS: Concurrent TCP Networking Layer & Thread Pool
// =========================================================================

bool test_thread_pool_concurrency() {
    kvstore::ThreadPool pool(4, 32);
    std::atomic<int> counter{0};

    const int total_tasks = 40;
    for (int i = 0; i < total_tasks; ++i) {
        bool submitted = pool.submit([&counter]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            counter++;
        });
        TEST_ASSERT(submitted, "Task submission should succeed");
    }

    pool.shutdown();
    TEST_ASSERT(counter == total_tasks, "All submitted tasks should complete after shutdown");
    TEST_ASSERT(pool.is_stopped(), "Pool should be stopped");

    return true;
}

bool test_concurrent_multi_client_tcp() {
    int test_port = 17379;
    kvstore::StorageEngine engine(64 * 1024, false);
    kvstore::TcpServer server(engine, nullptr, test_port, "127.0.0.1", 4);

    TEST_ASSERT(server.start(true), "Server starts in thread pool mode");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const int client_count = 10;
    std::vector<std::thread> client_threads;
    std::atomic<int> successful_clients{0};

    for (int i = 0; i < client_count; ++i) {
        client_threads.emplace_back([test_port, i, &successful_clients]() {
            socket_t s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
            if (s == INVALID_SOCKET_HANDLE) return;

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(test_port);
            inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

            if (connect(s, (struct sockaddr*)&addr, sizeof(addr)) != 0) {
                closesocket(s);
                return;
            }

            std::string k = "c_key_" + std::to_string(i);
            std::string v = "c_val_" + std::to_string(i);

            // Send SET command
            std::string set_cmd = "SET " + k + " " + v + "\r\n";
            send(s, set_cmd.data(), static_cast<int>(set_cmd.size()), 0);

            char rx[256] = {0};
            int r = recv(s, rx, sizeof(rx) - 1, 0);
            if (r <= 0 || std::string(rx, r) != "+OK\r\n") {
                closesocket(s);
                return;
            }

            // Send GET command
            std::string get_cmd = "GET " + k + "\r\n";
            send(s, get_cmd.data(), static_cast<int>(get_cmd.size()), 0);

            memset(rx, 0, sizeof(rx));
            r = recv(s, rx, sizeof(rx) - 1, 0);
            std::string expected = "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n";
            if (r > 0 && std::string(rx, r) == expected) {
                successful_clients++;
            }

            closesocket(s);
        });
    }

    for (auto& t : client_threads) {
        t.join();
    }

    TEST_ASSERT(successful_clients == client_count, "All concurrent clients should succeed");
    server.stop();

    return true;
}

// =========================================================================
// PHASE 4 UNIT TESTS: Append-Only File (AOF) Persistence & Recovery
// =========================================================================

bool test_aof_append_and_durability_policies() {
    std::string test_aof = "test_durability.aof";
    if (std::filesystem::exists(test_aof)) {
        std::filesystem::remove(test_aof);
    }

    // Test ALWAYS policy
    {
        kvstore::AofManager aof(test_aof, kvstore::AofSyncPolicy::ALWAYS);
        TEST_ASSERT(aof.open(), "AOF open should succeed");

        kvstore::Command cmd1{"SET", {"foo", "bar"}};
        TEST_ASSERT(aof.append(cmd1), "Append command should succeed");
        TEST_ASSERT(aof.get_file_size() > 0, "File size should be > 0 immediately under ALWAYS");

        aof.close();
    }

    // Verify file content starts with RESP array
    TEST_ASSERT(std::filesystem::file_size(test_aof) > 0, "File persists on disk");
    std::filesystem::remove(test_aof);

    return true;
}

bool test_aof_crash_recovery_and_ttl() {
    std::string test_aof = "test_recovery.aof";
    if (std::filesystem::exists(test_aof)) {
        std::filesystem::remove(test_aof);
    }

    // Step 1: Simulate server session executing mutating commands
    {
        kvstore::StorageEngine engine1(10240, false);
        kvstore::AofManager aof(test_aof, kvstore::AofSyncPolicy::ALWAYS);
        aof.open();

        kvstore::Command cmd_set1{"SET", {"user:1", "Alice"}};
        kvstore::CommandRouter::execute(cmd_set1, engine1, &aof);

        kvstore::Command cmd_set2{"SET", {"user:2", "Bob"}};
        kvstore::CommandRouter::execute(cmd_set2, engine1, &aof);

        // Overwrite user:1 with Charlie
        kvstore::Command cmd_overwrite{"SET", {"user:1", "Charlie"}};
        kvstore::CommandRouter::execute(cmd_overwrite, engine1, &aof);

        // Key with TTL
        kvstore::Command cmd_ttl{"SET", {"temp_session", "secret", "EX", "10"}};
        kvstore::CommandRouter::execute(cmd_ttl, engine1, &aof);

        // Key created and then deleted
        kvstore::Command cmd_del_key{"SET", {"delete_me", "temp"}};
        kvstore::CommandRouter::execute(cmd_del_key, engine1, &aof);

        kvstore::Command cmd_del{"DEL", {"delete_me"}};
        kvstore::CommandRouter::execute(cmd_del, engine1, &aof);

        // Simulated crash (close AOF without in-memory dump)
        aof.close();
    }

    // Step 2: Simulate restart from crashed state into a fresh engine
    {
        kvstore::StorageEngine engine2(10240, false);
        kvstore::AofManager recovery_aof(test_aof, kvstore::AofSyncPolicy::ALWAYS);

        size_t replayed = recovery_aof.load_and_replay(engine2);
        TEST_ASSERT(replayed >= 5, "Replayed command count should match");

        // Verify state
        auto u1 = engine2.get("user:1");
        TEST_ASSERT(u1.has_value() && *u1 == "Charlie", "user:1 should be restored as Charlie (overwrite preserved)");

        auto u2 = engine2.get("user:2");
        TEST_ASSERT(u2.has_value() && *u2 == "Bob", "user:2 should be Bob");

        auto del_check = engine2.get("delete_me");
        TEST_ASSERT(!del_check.has_value(), "delete_me should NOT exist after replay");

        auto temp = engine2.get("temp_session");
        TEST_ASSERT(temp.has_value() && *temp == "secret", "temp_session restored");
        int64_t remaining_ttl = engine2.ttl("temp_session");
        TEST_ASSERT(remaining_ttl > 0 && remaining_ttl <= 10, "Remaining TTL restored accurately");
    }

    std::filesystem::remove(test_aof);
    return true;
}

bool test_aof_compaction_rewrite() {
    std::string test_aof = "test_compact.aof";
    if (std::filesystem::exists(test_aof)) {
        std::filesystem::remove(test_aof);
    }

    kvstore::StorageEngine engine(10240, false);
    kvstore::AofManager aof(test_aof, kvstore::AofSyncPolicy::ALWAYS);
    aof.open();

    // Perform 50 overwrites on the same key
    for (int i = 0; i < 50; ++i) {
        kvstore::Command cmd{"SET", {"counter", std::to_string(i)}};
        kvstore::CommandRouter::execute(cmd, engine, &aof);
    }

    size_t size_before_rewrite = aof.get_file_size();
    TEST_ASSERT(size_before_rewrite > 500, "Uncompacted AOF should contain all 50 SET statements");

    // Perform BGREWRITEAOF compaction
    bool rewritten = aof.rewrite(engine);
    TEST_ASSERT(rewritten, "AOF rewrite should succeed");

    size_t size_after_rewrite = aof.get_file_size();
    TEST_ASSERT(size_after_rewrite < size_before_rewrite, "Compacted AOF must be significantly smaller");

    aof.close();

    // Verify recovery from compacted AOF
    kvstore::StorageEngine fresh_engine(10240, false);
    kvstore::AofManager fresh_aof(test_aof);
    size_t replayed = fresh_aof.load_and_replay(fresh_engine);
    TEST_ASSERT(replayed == 1, "Compacted AOF should contain only 1 minimal SET statement");

    auto val = fresh_engine.get("counter");
    TEST_ASSERT(val.has_value() && *val == "49", "Final compacted value should be 49");

    fresh_aof.close();
    std::filesystem::remove(test_aof);
    return true;
}

// =========================================================================
// PHASE 5 UNIT TESTS: Observability, Telemetry & INFO Command
// =========================================================================

bool test_telemetry_and_info_command() {
    kvstore::StorageEngine engine(1024, false);
    std::string test_aof = "test_telemetry.aof";
    kvstore::AofManager aof(test_aof, kvstore::AofSyncPolicy::EVERYSEC);
    aof.open();

    // Execute operations to generate telemetry
    kvstore::CommandRouter::execute({"SET", {"telemetry_k", "val"}}, engine, &aof, 2);
    kvstore::CommandRouter::execute({"GET", {"telemetry_k"}}, engine, &aof, 2); // Hit
    kvstore::CommandRouter::execute({"GET", {"missing_k"}}, engine, &aof, 2);   // Miss

    auto info_resp = kvstore::CommandRouter::execute({"INFO", {}}, engine, &aof, 3);
    TEST_ASSERT(info_resp.get_type() == kvstore::Response::Type::BULK_STRING, "INFO returns bulk string");

    const std::string& info = info_resp.get_string_value();
    TEST_ASSERT(info.find("total_commands:") != std::string::npos, "INFO includes total_commands");
    TEST_ASSERT(info.find("keyspace_hits:1") != std::string::npos, "INFO includes keyspace_hits:1");
    TEST_ASSERT(info.find("keyspace_misses:1") != std::string::npos, "INFO includes keyspace_misses:1");
    TEST_ASSERT(info.find("hit_ratio:0.5000") != std::string::npos, "INFO includes hit_ratio:0.5000");
    TEST_ASSERT(info.find("evicted_keys:") != std::string::npos, "INFO includes evicted_keys");
    TEST_ASSERT(info.find("expired_keys:") != std::string::npos, "INFO includes expired_keys");
    TEST_ASSERT(info.find("connected_clients:3") != std::string::npos, "INFO includes connected_clients:3");
    TEST_ASSERT(info.find("used_memory_bytes:") != std::string::npos, "INFO includes used_memory_bytes");
    TEST_ASSERT(info.find("aof_enabled:1") != std::string::npos, "INFO includes aof_enabled:1");
    TEST_ASSERT(info.find("aof_sync_policy:everysec") != std::string::npos, "INFO includes aof_sync_policy:everysec");

    aof.close();
    std::filesystem::remove(test_aof);
    return true;
}

// =========================================================================
// MAIN ENTRY POINT FOR TESTS
// =========================================================================

int main() {
    std::cout << "=======================================================\n";
    std::cout << " Running Custom Key-Value Store Verification Suite\n";
    std::cout << "=======================================================\n\n";

    std::cout << "--- Phase 1: Core O(1) Storage Engine (LRU + TTL) ---\n";
    RUN_TEST(test_basic_set_get);
    RUN_TEST(test_overwrites_and_memory_tracking);
    RUN_TEST(test_single_item_rejection);
    RUN_TEST(test_capacity_eviction_order_lru);
    RUN_TEST(test_passive_ttl_expiry);
    RUN_TEST(test_active_ttl_expiry_worker);
    RUN_TEST(test_active_ttl_expiry_manual_sampling);
    RUN_TEST(test_multithreaded_concurrency);

    std::cout << "\n--- Phase 2: Wire Protocol & Command Dispatcher ---\n";
    RUN_TEST(test_protocol_partial_reads_and_fragmentation);
    RUN_TEST(test_protocol_pipelining);
    RUN_TEST(test_protocol_resp_multibulk_parsing);
    RUN_TEST(test_protocol_quoted_tokens_and_escapes);
    RUN_TEST(test_protocol_syntax_errors_and_edge_cases);
    RUN_TEST(test_command_router_dispatch);

    std::cout << "\n--- Phase 3: Concurrent TCP Networking & Thread Pool ---\n";
    RUN_TEST(test_thread_pool_concurrency);
    RUN_TEST(test_concurrent_multi_client_tcp);

    std::cout << "\n--- Phase 4: AOF Persistence & Crash Recovery ---\n";
    RUN_TEST(test_aof_append_and_durability_policies);
    RUN_TEST(test_aof_crash_recovery_and_ttl);
    RUN_TEST(test_aof_compaction_rewrite);

    std::cout << "\n--- Phase 5: Observability & Telemetry ---\n";
    RUN_TEST(test_telemetry_and_info_command);

    std::cout << "\n=======================================================\n";
    std::cout << " Summary: " << g_tests_passed << " / " << g_tests_run << " tests passed.\n";
    std::cout << "=======================================================\n";

    return (g_tests_passed == g_tests_run) ? 0 : 1;
}
