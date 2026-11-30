#include <iostream>
#include <vector>
#include <string>
#include <thread>
#include <atomic>
#include <chrono>
#include <algorithm>
#include <random>
#include <iomanip>
#include <cstring>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET socket_t;
#define INVALID_SOCKET_HANDLE INVALID_SOCKET
#define SOCKET_ERROR_CODE SOCKET_ERROR
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
typedef int socket_t;
#define INVALID_SOCKET_HANDLE (-1)
#define SOCKET_ERROR_CODE (-1)
#define closesocket close
#endif

struct BenchmarkConfig {
    std::string host = "127.0.0.1";
    int port = 6379;
    int clients = 20;
    int total_requests = 100000;
    int read_percentage = 80;
    int keyspace = 10000;
    int val_size = 64;
};

bool send_all(socket_t sock, const std::string& data) {
    int total_sent = 0;
    int to_send = static_cast<int>(data.size());
    while (total_sent < to_send) {
        int sent = send(sock, data.data() + total_sent, to_send - total_sent, 0);
        if (sent <= 0) return false;
        total_sent += sent;
    }
    return true;
}

bool read_response(socket_t sock, char* buf, size_t buf_size) {
    int bytes = recv(sock, buf, static_cast<int>(buf_size - 1), 0);
    if (bytes <= 0) return false;
    buf[bytes] = '\0';
    return true;
}

std::string fetch_info(const std::string& host, int port) {
    socket_t s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET_HANDLE) return "";

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

    if (connect(s, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR_CODE) {
        closesocket(s);
        return "";
    }

    send_all(s, "INFO\r\n");
    char buf[4096] = {0};
    int n = recv(s, buf, sizeof(buf) - 1, 0);
    closesocket(s);
    return (n > 0) ? std::string(buf, n) : "";
}

int main(int argc, char* argv[]) {
    BenchmarkConfig config;

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc) config.host = argv[++i];
        else if (arg == "--port" && i + 1 < argc) config.port = std::stoi(argv[++i]);
        else if (arg == "--clients" && i + 1 < argc) config.clients = std::stoi(argv[++i]);
        else if (arg == "--requests" && i + 1 < argc) config.total_requests = std::stoi(argv[++i]);
        else if (arg == "--read-pct" && i + 1 < argc) config.read_percentage = std::stoi(argv[++i]);
        else if (arg == "--keyspace" && i + 1 < argc) config.keyspace = std::stoi(argv[++i]);
        else if (arg == "--help") {
            std::cout << "Usage: kvstore_benchmark [OPTIONS]\n"
                      << "  --host <ip>          Server IP (default: 127.0.0.1)\n"
                      << "  --port <port>        Server Port (default: 6379)\n"
                      << "  --clients <count>    Number of concurrent client connections (10-50, default: 20)\n"
                      << "  --requests <count>   Total number of operations (default: 100000)\n"
                      << "  --read-pct <0-100>   Percentage of GET requests (default: 80)\n"
                      << "  --keyspace <count>   Key range size to test eviction pressure (default: 10000)\n";
            return 0;
        }
    }

#ifdef _WIN32
    WSADATA wsa;
    WSAStartup(MAKEWORD(2, 2), &wsa);
#endif

    std::cout << "=======================================================\n";
    std::cout << " Custom Key-Value Store Multi-Threaded Benchmark Harness\n";
    std::cout << " Target:             " << config.host << ":" << config.port << "\n";
    std::cout << " Concurrent Clients: " << config.clients << "\n";
    std::cout << " Total Requests:     " << config.total_requests << "\n";
    std::cout << " Workload Ratio:     " << config.read_percentage << "% GET / " << (100 - config.read_percentage) << "% SET\n";
    std::cout << " Key Space:          " << config.keyspace << " keys (simulating eviction pressure)\n";
    std::cout << "=======================================================\n\n";

    std::string pre_info = fetch_info(config.host, config.port);
    if (pre_info.empty()) {
        std::cerr << "Failed to connect to server at " << config.host << ":" << config.port << std::endl;
        return 1;
    }

    std::string payload_val(config.val_size, 'X');
    int requests_per_client = config.total_requests / config.clients;
    std::vector<std::vector<double>> client_latencies(config.clients);
    std::atomic<int> completed_ops{0};
    std::atomic<int> failed_ops{0};

    auto start_time = std::chrono::high_resolution_clock::now();

    std::vector<std::thread> threads;
    threads.reserve(config.clients);

    for (int t = 0; t < config.clients; ++t) {
        threads.emplace_back([t, &config, requests_per_client, &payload_val, &client_latencies, &completed_ops, &failed_ops]() {
            socket_t s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
            if (s == INVALID_SOCKET_HANDLE) {
                failed_ops += requests_per_client;
                return;
            }

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(config.port);
            inet_pton(AF_INET, config.host.c_str(), &addr.sin_addr);

            if (connect(s, (struct sockaddr*)&addr, sizeof(addr)) == SOCKET_ERROR_CODE) {
                closesocket(s);
                failed_ops += requests_per_client;
                return;
            }

            std::mt19937 rng(1337 + t);
            std::uniform_int_distribution<int> pct_dist(0, 99);
            std::uniform_int_distribution<int> key_dist(0, config.keyspace - 1);

            client_latencies[t].reserve(requests_per_client);
            char rx_buf[1024];

            for (int i = 0; i < requests_per_client; ++i) {
                int key_id = key_dist(rng);
                std::string key = "key_" + std::to_string(key_id);
                bool is_read = (pct_dist(rng) < config.read_percentage);

                std::string cmd_str;
                if (is_read) {
                    cmd_str = "GET " + key + "\r\n";
                } else {
                    cmd_str = "SET " + key + " " + payload_val + "\r\n";
                }

                auto t1 = std::chrono::high_resolution_clock::now();
                if (!send_all(s, cmd_str)) {
                    failed_ops++;
                    break;
                }
                if (!read_response(s, rx_buf, sizeof(rx_buf))) {
                    failed_ops++;
                    break;
                }
                auto t2 = std::chrono::high_resolution_clock::now();

                double lat_us = std::chrono::duration<double, std::micro>(t2 - t1).count();
                client_latencies[t].push_back(lat_us);
                completed_ops++;
            }

            closesocket(s);
        });
    }

    for (auto& th : threads) {
        th.join();
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    double total_sec = std::chrono::duration<double>(end_time - start_time).count();

    // Aggregate latencies
    std::vector<double> all_latencies;
    all_latencies.reserve(config.total_requests);
    for (const auto& lats : client_latencies) {
        all_latencies.insert(all_latencies.end(), lats.begin(), lats.end());
    }

    std::sort(all_latencies.begin(), all_latencies.end());

    double throughput = (total_sec > 0) ? (completed_ops.load() / total_sec) : 0;
    double p50 = all_latencies.empty() ? 0 : all_latencies[all_latencies.size() * 50 / 100] / 1000.0;
    double p95 = all_latencies.empty() ? 0 : all_latencies[all_latencies.size() * 95 / 100] / 1000.0;
    double p99 = all_latencies.empty() ? 0 : all_latencies[all_latencies.size() * 99 / 100] / 1000.0;
    double min_lat = all_latencies.empty() ? 0 : all_latencies.front() / 1000.0;
    double max_lat = all_latencies.empty() ? 0 : all_latencies.back() / 1000.0;

    std::string post_info = fetch_info(config.host, config.port);

    std::cout << "---------------- Benchmark Results ----------------\n";
    std::cout << "Completed Operations:  " << completed_ops.load() << "\n";
    std::cout << "Failed Operations:     " << failed_ops.load() << "\n";
    std::cout << "Total Elapsed Time:    " << std::fixed << std::setprecision(3) << total_sec << " seconds\n";
    std::cout << "Throughput:            " << std::fixed << std::setprecision(2) << throughput << " ops/sec\n\n";

    std::cout << "Latency Distribution (round-trip):\n";
    std::cout << "  Min:  " << std::fixed << std::setprecision(3) << min_lat << " ms\n";
    std::cout << "  p50:  " << std::fixed << std::setprecision(3) << p50 << " ms\n";
    std::cout << "  p95:  " << std::fixed << std::setprecision(3) << p95 << " ms\n";
    std::cout << "  p99:  " << std::fixed << std::setprecision(3) << p99 << " ms\n";
    std::cout << "  Max:  " << std::fixed << std::setprecision(3) << max_lat << " ms\n";
    std::cout << "---------------------------------------------------\n\n";

    std::cout << "Server Telemetry After Stress Run:\n";
    std::cout << post_info << "\n";

#ifdef _WIN32
    WSACleanup();
#endif
    return 0;
}
