#include "storage_engine.h"
#include "tcp_server.h"
#include "aof.h"

#include <iostream>
#include <string>
#include <csignal>
#include <atomic>
#include <memory>

static std::atomic<bool> g_stop_requested{false};
static kvstore::TcpServer* g_server = nullptr;

void signal_handler(int sig) {
    if (sig == SIGINT || sig == SIGTERM) {
        std::cout << "\n[Main] Shutdown signal received (" << sig << "). Stopping server cleanly..." << std::endl;
        g_stop_requested = true;
        if (g_server) {
            g_server->stop();
        }
    }
}

size_t parse_memory_str(const std::string& str) {
    if (str.empty()) return 64 * 1024 * 1024;
    size_t multiplier = 1;
    std::string num_str = str;
    char unit = std::toupper(str.back());
    if (unit == 'B' && str.size() > 1) {
        char prev = std::toupper(str[str.size() - 2]);
        if (prev == 'K') { multiplier = 1024; num_str = str.substr(0, str.size() - 2); }
        else if (prev == 'M') { multiplier = 1024 * 1024; num_str = str.substr(0, str.size() - 2); }
        else if (prev == 'G') { multiplier = 1024 * 1024 * 1024; num_str = str.substr(0, str.size() - 2); }
        else { num_str = str.substr(0, str.size() - 1); }
    } else if (unit == 'K') {
        multiplier = 1024; num_str = str.substr(0, str.size() - 1);
    } else if (unit == 'M') {
        multiplier = 1024 * 1024; num_str = str.substr(0, str.size() - 1);
    } else if (unit == 'G') {
        multiplier = 1024 * 1024 * 1024; num_str = str.substr(0, str.size() - 1);
    }
    try {
        return std::stoull(num_str) * multiplier;
    } catch (...) {
        return 64 * 1024 * 1024;
    }
}

int main(int argc, char* argv[]) {
    int port = 6379;
    std::string host = "127.0.0.1";
    size_t max_memory_bytes = 64 * 1024 * 1024; // 64 MB
    int active_expiry_interval_ms = 100;
    size_t worker_threads = 4;
    bool enable_aof = true;
    std::string aof_file = "appendonly.aof";
    std::string aof_policy_str = "everysec";

    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) {
            port = std::stoi(argv[++i]);
        } else if (arg == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (arg == "--max-memory" && i + 1 < argc) {
            max_memory_bytes = parse_memory_str(argv[++i]);
        } else if (arg == "--active-expiry-ms" && i + 1 < argc) {
            active_expiry_interval_ms = std::stoi(argv[++i]);
        } else if (arg == "--threads" && i + 1 < argc) {
            worker_threads = static_cast<size_t>(std::stoi(argv[++i]));
        } else if (arg == "--aof" && i + 1 < argc) {
            enable_aof = (std::stoi(argv[++i]) != 0);
        } else if (arg == "--aof-file" && i + 1 < argc) {
            aof_file = argv[++i];
        } else if (arg == "--aof-policy" && i + 1 < argc) {
            aof_policy_str = argv[++i];
        } else if (arg == "--help") {
            std::cout << "Usage: kvstore_server [OPTIONS]\n"
                      << "  --port <port>                 TCP port to listen on (default: 6379)\n"
                      << "  --host <ip>                   IP address to bind to (default: 127.0.0.1)\n"
                      << "  --max-memory <bytes|KB|MB|GB> Maximum memory limit for LRU cache (default: 64MB)\n"
                      << "  --active-expiry-ms <ms>       Active expiration thread wake interval (default: 100ms)\n"
                      << "  --threads <count>             Worker threads in network Thread Pool (default: 4)\n"
                      << "  --aof <0|1>                   Enable Append-Only File persistence (default: 1)\n"
                      << "  --aof-file <path>             AOF file path (default: appendonly.aof)\n"
                      << "  --aof-policy <always|everysec|no> Durability fsync policy (default: everysec)\n";
            return 0;
        }
    }

    std::cout << "=======================================================\n";
    std::cout << " Custom In-Memory Key-Value Store (RESP-Lite + O(1) LRU)\n";
    std::cout << " Port:            " << port << "\n";
    std::cout << " Host:            " << host << "\n";
    std::cout << " Max Memory:      " << max_memory_bytes << " bytes\n";
    std::cout << " Active Expiry:   every " << active_expiry_interval_ms << " ms\n";
    std::cout << " Network Workers: " << worker_threads << " threads (Bounded Thread Pool)\n";
    std::cout << " AOF Persistence: " << (enable_aof ? "Enabled (" + aof_policy_str + ", " + aof_file + ")" : "Disabled") << "\n";
    std::cout << "=======================================================\n";

    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    kvstore::StorageEngine engine(max_memory_bytes, true, std::chrono::milliseconds(active_expiry_interval_ms));

    // Phase 4: AOF Startup Recovery
    std::unique_ptr<kvstore::AofManager> aof_manager;
    if (enable_aof) {
        auto policy = kvstore::AofManager::parse_policy(aof_policy_str);
        aof_manager = std::make_unique<kvstore::AofManager>(aof_file, policy);

        std::cout << "[AOF] Checking for existing AOF log for startup recovery..." << std::endl;
        size_t replayed = aof_manager->load_and_replay(engine);
        std::cout << "[AOF] Startup recovery complete: replayed " << replayed << " commands. Current keys: "
                  << engine.size() << " (" << engine.get_current_bytes() << " bytes used)" << std::endl;

        if (!aof_manager->open()) {
            std::cerr << "[AOF] Warning: Could not open AOF for live logging." << std::endl;
        }
    }

    kvstore::TcpServer server(engine, aof_manager.get(), port, host, worker_threads);
    g_server = &server;

    if (!server.start(false)) {
        std::cerr << "Failed to start server." << std::endl;
        return 1;
    }

    return 0;
}
