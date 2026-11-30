#pragma once

#include "storage_engine.h"
#include "protocol.h"
#include "command_router.h"
#include <string>
#include <atomic>
#include <thread>
#include <vector>
#include <mutex>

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

namespace kvstore {

class TcpServer {
public:
    TcpServer(StorageEngine& engine, int port = 6379, const std::string& host = "127.0.0.1");
    ~TcpServer();

    // Start server (blocking or non-blocking)
    bool start(bool non_blocking = false);
    void stop();

    bool is_running() const { return running_.load(); }
    int get_port() const { return port_; }

private:
    void accept_loop();
    void handle_client(socket_t client_sock);
    bool init_sockets();
    void cleanup_sockets();

    StorageEngine& engine_;
    int port_;
    std::string host_;
    socket_t listen_sock_{INVALID_SOCKET_HANDLE};

    std::atomic<bool> running_{false};
    std::thread accept_thread_;

    std::mutex client_threads_mutex_;
    std::vector<std::thread> client_threads_;
};

} // namespace kvstore
