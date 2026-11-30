#include "storage_engine.h"
#include "protocol.h"
#include "command_router.h"
#include "tcp_server.h"

#include <iostream>
#include <cassert>
#include <chrono>
#include <thread>
#include <vector>
#include <string>
#include <sstream>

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
    // Capacity 100 bytes
    kvstore::StorageEngine engine(100, false);

    // Insert "k1", "val1" -> 2 + 4 = 6 bytes
    TEST_ASSERT(engine.set("k1", "val1"), "SET k1 val1 failed");
    TEST_ASSERT(engine.get_current_bytes() == 6, "Memory should be 6 bytes");

    // Overwrite "k1" with larger value "val1_extended" -> 2 + 13 = 15 bytes
    TEST_ASSERT(engine.set("k1", "val1_extended"), "Overwrite SET k1 failed");
    TEST_ASSERT(engine.get_current_bytes() == 15, "Memory should be 15 bytes after expansion");
    auto val1 = engine.get("k1");
    TEST_ASSERT(val1.has_value() && *val1 == "val1_extended", "GET k1 should return updated value");

    // Overwrite "k1" with smaller value "v" -> 2 + 1 = 3 bytes
    TEST_ASSERT(engine.set("k1", "v"), "Overwrite SET k1 with smaller value failed");
    TEST_ASSERT(engine.get_current_bytes() == 3, "Memory should shrink to 3 bytes");

    // Delete "k1"
    TEST_ASSERT(engine.del("k1"), "DEL k1 should return true");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory should be 0 after delete");
    TEST_ASSERT(!engine.get("k1").has_value(), "GET k1 after DEL should return nullopt");

    return true;
}

bool test_single_item_rejection() {
    // Max capacity 10 bytes
    kvstore::StorageEngine engine(10, false);

    // Single item size = 4 ("key1") + 7 ("val1234") = 11 bytes > 10 bytes
    bool result = engine.set("key1", "val1234");
    TEST_ASSERT(!result, "Item larger than max_bytes must be rejected");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must remain 0 after rejection");
    TEST_ASSERT(!engine.get("key1").has_value(), "Rejected item must not exist in cache");

    // Exactly 10 bytes: 4 ("key1") + 6 ("val123") = 10 bytes -> should succeed
    TEST_ASSERT(engine.set("key1", "val123"), "Item fitting max_bytes exactly should succeed");
    TEST_ASSERT(engine.get_current_bytes() == 10, "Memory should be 10 bytes");

    return true;
}

bool test_capacity_eviction_order_lru() {
    // Max capacity 12 bytes
    // Each entry: key (2 bytes) + val (2 bytes) = 4 bytes
    // So engine can hold at most 3 entries: 3 * 4 = 12 bytes
    kvstore::StorageEngine engine(12, false);

    TEST_ASSERT(engine.set("k1", "v1"), "Insert k1"); // Current: [k1]
    TEST_ASSERT(engine.set("k2", "v2"), "Insert k2"); // Current: [k2, k1]
    TEST_ASSERT(engine.set("k3", "v3"), "Insert k3"); // Current: [k3, k2, k1]
    TEST_ASSERT(engine.get_current_bytes() == 12, "Should have 12 bytes");

    // Access k1 -> moves k1 to MRU (front): [k1, k3, k2]
    // The LRU tail is now k2!
    auto v1 = engine.get("k1");
    TEST_ASSERT(v1.has_value() && *v1 == "v1", "GET k1 should return v1");

    // Insert k4 (4 bytes) -> triggers eviction from tail.
    // k2 should be evicted!
    TEST_ASSERT(engine.set("k4", "v4"), "Insert k4");
    TEST_ASSERT(engine.get_current_bytes() == 12, "Current bytes should still be 12");

    TEST_ASSERT(!engine.get("k2").has_value(), "k2 should have been evicted (it was LRU tail)");
    TEST_ASSERT(engine.get("k1").has_value(), "k1 should still exist (it was accessed recently)");
    TEST_ASSERT(engine.get("k3").has_value(), "k3 should still exist");
    TEST_ASSERT(engine.get("k4").has_value(), "k4 should exist");

    // Now state is: [k4, k3, k1] (k1 accessed earlier, k3 accessed, k4 inserted)
    // Access k3: [k3, k4, k1] -> LRU tail is now k1.
    engine.get("k3");
    // Insert k5 (4 bytes) -> evicts k1!
    TEST_ASSERT(engine.set("k5", "v5"), "Insert k5");
    TEST_ASSERT(!engine.get("k1").has_value(), "k1 should have been evicted");
    TEST_ASSERT(engine.get("k3").has_value(), "k3 should still exist");
    TEST_ASSERT(engine.get("k4").has_value(), "k4 should still exist");
    TEST_ASSERT(engine.get("k5").has_value(), "k5 should exist");

    // Test multi-item eviction:
    // Insert k6 with key (2 bytes) + value (6 bytes) = 8 bytes.
    // Capacity 12, so current entries must be evicted until 12 - 8 = 4 bytes remain.
    // Tail entries are k1 already evicted, list is [k5, k3, k4].
    // k4 and k3 will be evicted, leaving k5 (4 bytes) + k6 (8 bytes) = 12 bytes!
    TEST_ASSERT(engine.set("k6", "v66666"), "Insert large k6 requiring 2 evictions");
    TEST_ASSERT(engine.get_current_bytes() == 12, "Current bytes should be 12");
    TEST_ASSERT(!engine.get("k4").has_value(), "k4 evicted");
    TEST_ASSERT(!engine.get("k3").has_value(), "k3 evicted");
    TEST_ASSERT(engine.get("k5").has_value(), "k5 preserved");
    TEST_ASSERT(engine.get("k6").has_value(), "k6 present");

    return true;
}

bool test_passive_ttl_expiry() {
    kvstore::StorageEngine engine(1024, false);

    // Set key with 1 second TTL
    TEST_ASSERT(engine.set("temp", "val", 1), "SET temp with TTL 1s");
    TEST_ASSERT(engine.ttl("temp") >= 0, "TTL should be >= 0 immediately");
    TEST_ASSERT(engine.get("temp").has_value(), "GET temp should hit immediately");

    // Wait 1.1 seconds for expiration
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Passive expiration on GET: should delete entry and return nullopt
    auto val = engine.get("temp");
    TEST_ASSERT(!val.has_value(), "GET temp after expiry must return nullopt (passive expiration)");
    TEST_ASSERT(engine.ttl("temp") == -2, "TTL temp after expiry must be -2 (not found)");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must be freed after passive expiration");

    // Test passive expiration on EXPIRE command
    TEST_ASSERT(engine.set("temp2", "val2", 1), "SET temp2 with TTL 1s");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    TEST_ASSERT(!engine.expire("temp2", 10), "EXPIRE on expired key must return false");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must be freed after passive expiration on EXPIRE");

    // Test passive expiration on DEL command
    TEST_ASSERT(engine.set("temp3", "val3", 1), "SET temp3 with TTL 1s");
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    TEST_ASSERT(!engine.del("temp3"), "DEL on expired key must return false (already expired)");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory must be freed");

    return true;
}

bool test_active_ttl_expiry_worker() {
    // Start engine with background worker running every 50ms, sampling 20 keys
    kvstore::StorageEngine engine(1024, true, std::chrono::milliseconds(50), 20);

    // Insert 5 keys with 1s TTL
    for (int i = 0; i < 5; ++i) {
        std::string k = "cold_key_" + std::to_string(i);
        engine.set(k, "data", 1);
    }

    TEST_ASSERT(engine.size() == 5, "Should have 5 keys initially");
    TEST_ASSERT(engine.get_current_bytes() > 0, "Memory should be non-zero");

    // Sleep for 1.3 seconds - do NOT call GET! Background worker should actively purge them
    std::this_thread::sleep_for(std::chrono::milliseconds(1300));

    // Background thread should have cleared the expired cold keys
    auto stats = engine.get_stats();
    TEST_ASSERT(stats.expired_active >= 5, "Background active worker should have purged all 5 expired keys");
    TEST_ASSERT(engine.size() == 0, "Cache size should be 0 after active purge");
    TEST_ASSERT(engine.get_current_bytes() == 0, "Memory should be 0 after active purge");

    return true;
}

bool test_active_ttl_expiry_manual_sampling() {
    // Engine with background worker disabled to test deterministic sampling
    kvstore::StorageEngine engine(1024, false);

    // Insert 4 keys with 1s TTL and 2 persistent keys
    engine.set("exp1", "v1", 1);
    engine.set("exp2", "v2", 1);
    engine.set("exp3", "v3", 1);
    engine.set("exp4", "v4", 1);
    engine.set("perm1", "p1");
    engine.set("perm2", "p2");

    TEST_ASSERT(engine.size() == 6, "Should have 6 keys");

    // Wait for expiration
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Sample and purge up to 10 keys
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
    const int ops_per_thread = 500;
    std::vector<std::thread> threads;

    for (int t = 0; t < num_threads; ++t) {
        threads.emplace_back([&engine, t, ops_per_thread]() {
            for (int i = 0; i < ops_per_thread; ++i) {
                std::string k = "key_" + std::to_string((t * ops_per_thread + i) % 100);
                std::string v = "val_" + std::to_string(i);

                if (i % 4 == 0) {
                    engine.set(k, v);
                } else if (i % 4 == 1) {
                    engine.get(k);
                } else if (i % 4 == 2) {
                    engine.set(k, v, 1); // 1s TTL
                } else {
                    engine.del(k);
                }
            }
        });
    }

    for (auto& th : threads) {
        th.join();
    }

    // Ensure memory invariants hold
    TEST_ASSERT(engine.get_current_bytes() <= engine.get_max_bytes(), "Memory limit respected under heavy concurrency");

    return true;
}

// =========================================================================
// PHASE 2 UNIT TESTS: Wire Protocol & Command Dispatcher
// =========================================================================

bool test_protocol_partial_reads_and_fragmentation() {
    kvstore::ClientBuffer buf;

    // Feed "SET mykey myvalue\r\n" in small fragments
    buf.append("S");
    auto res1 = buf.parse_next_commands();
    TEST_ASSERT(res1.empty(), "Incomplete command should return empty");

    buf.append("ET my");
    auto res2 = buf.parse_next_commands();
    TEST_ASSERT(res2.empty(), "Still incomplete command should return empty");

    buf.append("key myval");
    auto res3 = buf.parse_next_commands();
    TEST_ASSERT(res3.empty(), "Still missing CRLF should return empty");

    buf.append("ue\r\n");
    auto res4 = buf.parse_next_commands();
    TEST_ASSERT(res4.size() == 1, "Should have parsed exactly 1 command now");
    TEST_ASSERT(res4[0].status == kvstore::ParseStatus::SUCCESS, "Parse status should be SUCCESS");
    TEST_ASSERT(res4[0].command.has_value(), "Command must be present");
    TEST_ASSERT(res4[0].command->name == "SET", "Command name should be SET");
    TEST_ASSERT(res4[0].command->args.size() == 2, "Command should have 2 args");
    TEST_ASSERT(res4[0].command->args[0] == "mykey", "Arg 0 should be mykey");
    TEST_ASSERT(res4[0].command->args[1] == "myvalue", "Arg 1 should be myvalue");
    TEST_ASSERT(buf.empty(), "Buffer should be empty after consuming command");

    return true;
}

bool test_protocol_pipelining() {
    kvstore::ClientBuffer buf;

    // Send 3 pipelined commands in a single buffer
    std::string pipeline = "PING\r\nSET k1 v1\r\nGET k1\r\n";
    buf.append(pipeline);

    auto results = buf.parse_next_commands();
    TEST_ASSERT(results.size() == 3, "Pipelined buffer should produce 3 commands");

    TEST_ASSERT(results[0].command->name == "PING", "Cmd 0 should be PING");
    TEST_ASSERT(results[1].command->name == "SET", "Cmd 1 should be SET");
    TEST_ASSERT(results[1].command->args[0] == "k1", "Cmd 1 arg 0 should be k1");
    TEST_ASSERT(results[2].command->name == "GET", "Cmd 2 should be GET");
    TEST_ASSERT(results[2].command->args[0] == "k1", "Cmd 2 arg 0 should be k1");
    TEST_ASSERT(buf.empty(), "Buffer should be completely consumed");

    // Partial pipeline: 2 complete commands + 1 fragment
    buf.append("DEL k1\r\nEXPIRE k2 10\r\nTTL k");
    auto partial_res = buf.parse_next_commands();
    TEST_ASSERT(partial_res.size() == 2, "Should return 2 complete commands");
    TEST_ASSERT(partial_res[0].command->name == "DEL", "Cmd 0 is DEL");
    TEST_ASSERT(partial_res[1].command->name == "EXPIRE", "Cmd 1 is EXPIRE");
    TEST_ASSERT(!buf.empty(), "Fragmented 'TTL k' should remain in buffer");

    // Finish fragment
    buf.append("2\r\n");
    auto finish_res = buf.parse_next_commands();
    TEST_ASSERT(finish_res.size() == 1, "Fragment completed to 1 command");
    TEST_ASSERT(finish_res[0].command->name == "TTL", "Cmd is TTL");
    TEST_ASSERT(finish_res[0].command->args[0] == "k2", "Arg is k2");
    TEST_ASSERT(buf.empty(), "Buffer is empty now");

    return true;
}

bool test_protocol_resp_multibulk_parsing() {
    kvstore::ClientBuffer buf;

    // RESP array: *3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n
    std::string resp = "*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$7\r\nmyvalue\r\n";

    // Feed in two chunks
    buf.append(resp.substr(0, 15));
    auto res1 = buf.parse_next_commands();
    TEST_ASSERT(res1.empty(), "Partial RESP array must not parse early");

    buf.append(resp.substr(15));
    auto res2 = buf.parse_next_commands();
    TEST_ASSERT(res2.size() == 1, "Complete RESP array should parse to 1 command");
    TEST_ASSERT(res2[0].command->name == "SET", "Command should be SET");
    TEST_ASSERT(res2[0].command->args.size() == 2, "2 args");
    TEST_ASSERT(res2[0].command->args[0] == "mykey", "mykey");
    TEST_ASSERT(res2[0].command->args[1] == "myvalue", "myvalue");

    return true;
}

bool test_protocol_quoted_tokens_and_escapes() {
    kvstore::ClientBuffer buf;

    // Quoted string with whitespace and escaped quotes
    buf.append("SET \"greeting message\" \"hello \\\"world\\\" test\" EX 60\r\n");
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1, "Should parse 1 command with quotes");
    TEST_ASSERT(res[0].command->name == "SET", "Cmd SET");
    TEST_ASSERT(res[0].command->args.size() == 4, "4 args");
    TEST_ASSERT(res[0].command->args[0] == "greeting message", "Key preserves whitespace");
    TEST_ASSERT(res[0].command->args[1] == "hello \"world\" test", "Value unescapes quotes");
    TEST_ASSERT(res[0].command->args[2] == "EX", "Arg 2 is EX");
    TEST_ASSERT(res[0].command->args[3] == "60", "Arg 3 is 60");

    return true;
}

bool test_protocol_syntax_errors_and_edge_cases() {
    kvstore::ClientBuffer buf;

    // Unclosed quote
    buf.append("SET mykey \"unclosed value\r\n");
    auto res = buf.parse_next_commands();
    TEST_ASSERT(res.size() == 1, "Should produce error result");
    TEST_ASSERT(res[0].status == kvstore::ParseStatus::SYNTAX_ERROR, "Status must be SYNTAX_ERROR on unclosed quote");

    // Empty lines (bare \r\n) should be safely ignored
    buf.append("\r\n\r\nPING\r\n\r\n");
    auto res2 = buf.parse_next_commands();
    TEST_ASSERT(res2.size() == 1, "Empty lines ignored, PING parsed");
    TEST_ASSERT(res2[0].command->name == "PING", "Parsed PING");

    // Invalid RESP multibulk count
    buf.append("*-5\r\n");
    auto res3 = buf.parse_next_commands();
    TEST_ASSERT(res3.size() == 1 && res3[0].status == kvstore::ParseStatus::SYNTAX_ERROR, "Negative multibulk length is an error");

    return true;
}

bool test_command_router_dispatch() {
    kvstore::StorageEngine engine(1024, false);

    // PING
    kvstore::Command ping_cmd{"PING", {}};
    auto resp = kvstore::CommandRouter::execute(ping_cmd, engine);
    TEST_ASSERT(resp.serialize() == "+PONG\r\n", "PING returns +PONG\\r\\n");

    kvstore::Command ping_msg{"PING", {"custom_msg"}};
    resp = kvstore::CommandRouter::execute(ping_msg, engine);
    TEST_ASSERT(resp.serialize() == "$10\r\ncustom_msg\r\n", "PING msg returns bulk string");

    // SET
    kvstore::Command set_cmd{"SET", {"key1", "val1"}};
    resp = kvstore::CommandRouter::execute(set_cmd, engine);
    TEST_ASSERT(resp.serialize() == "+OK\r\n", "SET returns +OK\\r\\n");

    // GET
    kvstore::Command get_cmd{"GET", {"key1"}};
    resp = kvstore::CommandRouter::execute(get_cmd, engine);
    TEST_ASSERT(resp.serialize() == "$4\r\nval1\r\n", "GET returns bulk string $4\\r\\nval1\\r\\n");

    // GET missing
    kvstore::Command get_missing{"GET", {"nonexistent"}};
    resp = kvstore::CommandRouter::execute(get_missing, engine);
    TEST_ASSERT(resp.serialize() == "$-1\r\n", "GET missing returns $-1\\r\\n");

    // SET with EX
    kvstore::Command set_ex{"SET", {"key_ex", "temp", "EX", "5"}};
    resp = kvstore::CommandRouter::execute(set_ex, engine);
    TEST_ASSERT(resp.serialize() == "+OK\r\n", "SET with EX returns +OK\\r\\n");

    // TTL
    kvstore::Command ttl_cmd{"TTL", {"key_ex"}};
    resp = kvstore::CommandRouter::execute(ttl_cmd, engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::INTEGER && resp.get_int_value() > 0, "TTL > 0");

    // EXPIRE
    kvstore::Command exp_cmd{"EXPIRE", {"key1", "100"}};
    resp = kvstore::CommandRouter::execute(exp_cmd, engine);
    TEST_ASSERT(resp.serialize() == ":1\r\n", "EXPIRE key returns :1\\r\\n");

    // KEYS
    kvstore::Command keys_cmd{"KEYS", {"*"}};
    resp = kvstore::CommandRouter::execute(keys_cmd, engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::ARRAY, "KEYS returns ARRAY");

    // DEL
    kvstore::Command del_cmd{"DEL", {"key1", "key_ex"}};
    resp = kvstore::CommandRouter::execute(del_cmd, engine);
    TEST_ASSERT(resp.serialize() == ":2\r\n", "DEL of 2 keys returns :2\\r\\n");

    // INFO
    kvstore::Command info_cmd{"INFO", {}};
    resp = kvstore::CommandRouter::execute(info_cmd, engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::BULK_STRING, "INFO returns bulk string");
    TEST_ASSERT(resp.get_string_value().find("used_memory:") != std::string::npos, "INFO includes used_memory");

    // OOM Rejection
    kvstore::StorageEngine small_engine(10, false);
    kvstore::Command huge_set{"SET", {"huge_key", "huge_val_exceeding_capacity"}};
    resp = kvstore::CommandRouter::execute(huge_set, small_engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::ERR_MSG, "Huge set must return -ERR OOM...");
    TEST_ASSERT(resp.serialize().find("OOM") != std::string::npos, "Error contains OOM");

    // Invalid syntax / arguments
    kvstore::Command bad_get{"GET", {}};
    resp = kvstore::CommandRouter::execute(bad_get, engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::ERR_MSG, "GET without args returns ERROR");

    kvstore::Command unknown{"UNKNOWN_CMD", {}};
    resp = kvstore::CommandRouter::execute(unknown, engine);
    TEST_ASSERT(resp.get_type() == kvstore::Response::Type::ERR_MSG, "Unknown cmd returns ERROR");

    return true;
}

// =========================================================================
// END-TO-END TCP INTEGRATION TEST
// =========================================================================

bool test_tcp_server_end_to_end() {
    int test_port = 16379;
    kvstore::StorageEngine engine(1024, false);
    kvstore::TcpServer server(engine, test_port, "127.0.0.1");

    TEST_ASSERT(server.start(true), "Server should start in non-blocking thread");
    // Give thread moment to bind and listen
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // Connect client socket
    socket_t sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    TEST_ASSERT(sock != INVALID_SOCKET_HANDLE, "Create client socket");

    sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(test_port);
    inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

    int conn = connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr));
    TEST_ASSERT(conn != SOCKET_ERROR_CODE, "Connect to TCP server");

    // Test 1: Send fragmented packet "PING\r\n"
    std::string ping_part1 = "PI";
    std::string ping_part2 = "NG\r\n";
    send(sock, ping_part1.data(), static_cast<int>(ping_part1.size()), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    send(sock, ping_part2.data(), static_cast<int>(ping_part2.size()), 0);

    char rx[512] = {0};
    int r = recv(sock, rx, sizeof(rx) - 1, 0);
    TEST_ASSERT(r > 0, "Received response from PING");
    TEST_ASSERT(std::string(rx, r) == "+PONG\r\n", "Response is +PONG\\r\\n");

    // Test 2: Pipelined commands over TCP
    std::string pipeline = "SET test_tcp hello\r\nGET test_tcp\r\n";
    send(sock, pipeline.data(), static_cast<int>(pipeline.size()), 0);

    std::string total_rx;
    while (total_rx.find("+OK\r\n$5\r\nhello\r\n") == std::string::npos) {
        memset(rx, 0, sizeof(rx));
        int rec = recv(sock, rx, sizeof(rx) - 1, 0);
        if (rec <= 0) break;
        total_rx.append(rx, rec);
    }
    TEST_ASSERT(total_rx == "+OK\r\n$5\r\nhello\r\n", "Pipelined TCP response matches expected");

    closesocket(sock);
    server.stop();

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

    std::cout << "\n--- End-to-End TCP Client/Server Integration ---\n";
    RUN_TEST(test_tcp_server_end_to_end);

    std::cout << "\n=======================================================\n";
    std::cout << " Summary: " << g_tests_passed << " / " << g_tests_run << " tests passed.\n";
    std::cout << "=======================================================\n";

    return (g_tests_passed == g_tests_run) ? 0 : 1;
}
