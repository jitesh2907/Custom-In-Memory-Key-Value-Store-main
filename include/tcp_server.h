#pragma once

#include "storage_engine.h"
#include "protocol.h"
#include "command_router.h"
#include "thread_pool.h"
#include "aof.h"

#include <string>
#include <atomic>
#include <thread>
#include <vector>
#include <unordered_set>
#include <mutex>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET socket_t;
#define INVALID_SOCKET_HANDLE INVALID_SOCKET
#define SOCKET_ERROR_CODE SOCKET_ERROR
#define SHUTDOWN_BOTH SD_BOTH
#else
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
typedef int socket_t;
#define INVALID_SOCKET_HANDLE (-1)
#define SOCKET_ERROR_CODE (-1)
#define closesocket close
#define SHUTDOWN_BOTH SHUT_RDWR
#endif

namespace kvstore {

class TcpServer {
public:
    TcpServer(StorageEngine& engine, 
              AofManager* aof = nullptr,
              int port = 6379, 
              const std::string& host = "127.0.0.1",
              size_t thread_pool_size = 4);
    ~TcpServer();

    // Start server (blocking or non-blocking in background accept thread)
    bool start(bool non_blocking = false);
    void stop();

    bool is_running() const { return running_.load(); }
    int get_port() const { return port_; }
    size_t get_connected_clients() const { return connected_clients_.load(); }

    static bool set_nonblocking(socket_t sock);

private:
    void accept_loop();
    void handle_client(socket_t client_sock);
    bool init_sockets();
    void cleanup_sockets();

    StorageEngine& engine_;
    AofManager* aof_;
    int port_;
    std::string host_;
    socket_t listen_sock_{INVALID_SOCKET_HANDLE};

    std::atomic<bool> running_{false};
    std::thread accept_thread_;

    // Option A: Thread Pool with bounded thread-safe queue
    ThreadPool thread_pool_;

    // Active client socket tracking for graceful shutdown and metrics
    mutable std::mutex clients_mutex_;
    std::unordered_set<socket_t> active_clients_;
    std::atomic<size_t> connected_clients_{0};
};

} // namespace kvstore
