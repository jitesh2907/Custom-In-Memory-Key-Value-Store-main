#include "tcp_server.h"
#include <iostream>
#include <cstring>
#include <algorithm>

namespace kvstore {

TcpServer::TcpServer(StorageEngine& engine, 
                     AofManager* aof,
                     int port, 
                     const std::string& host,
                     size_t thread_pool_size)
    : engine_(engine), 
      aof_(aof),
      port_(port), 
      host_(host),
      thread_pool_(thread_pool_size, 2048) {
}

TcpServer::~TcpServer() {
    stop();
}

bool TcpServer::set_nonblocking(socket_t sock) {
#ifdef _WIN32
    u_long mode = 1;
    return ioctlsocket(sock, FIONBIO, &mode) == 0;
#else
    int flags = fcntl(sock, F_GETFL, 0);
    if (flags == -1) return false;
    return fcntl(sock, F_SETFL, flags | O_NONBLOCK) == 0;
#endif
}

bool TcpServer::init_sockets() {
#ifdef _WIN32
    WSADATA wsaData;
    int res = WSAStartup(MAKEWORD(2, 2), &wsaData);
    if (res != 0) {
        std::cerr << "[TcpServer] WSAStartup failed with error: " << res << std::endl;
        return false;
    }
#endif
    return true;
}

void TcpServer::cleanup_sockets() {
#ifdef _WIN32
    WSACleanup();
#endif
}

bool TcpServer::start(bool non_blocking) {
    if (running_.exchange(true)) {
        return false; // Already running
    }

    if (!init_sockets()) {
        running_ = false;
        return false;
    }

    listen_sock_ = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listen_sock_ == INVALID_SOCKET_HANDLE) {
        std::cerr << "[TcpServer] Failed to create socket." << std::endl;
        cleanup_sockets();
        running_ = false;
        return false;
    }

    int opt = 1;
#ifdef _WIN32
    setsockopt(listen_sock_, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#else
    setsockopt(listen_sock_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    sockaddr_in server_addr{};
    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(static_cast<uint16_t>(port_));
    if (inet_pton(AF_INET, host_.c_str(), &server_addr.sin_addr) <= 0) {
        server_addr.sin_addr.s_addr = INADDR_ANY;
    }

    if (bind(listen_sock_, (struct sockaddr*)&server_addr, sizeof(server_addr)) == SOCKET_ERROR_CODE) {
        std::cerr << "[TcpServer] Failed to bind socket on " << host_ << ":" << port_ << std::endl;
        closesocket(listen_sock_);
        listen_sock_ = INVALID_SOCKET_HANDLE;
        cleanup_sockets();
        running_ = false;
        return false;
    }

    if (listen(listen_sock_, SOMAXCONN) == SOCKET_ERROR_CODE) {
        std::cerr << "[TcpServer] Failed to listen on socket." << std::endl;
        closesocket(listen_sock_);
        listen_sock_ = INVALID_SOCKET_HANDLE;
        cleanup_sockets();
        running_ = false;
        return false;
    }

    // Set non-blocking on listening socket
    set_nonblocking(listen_sock_);

    std::cout << "[TcpServer] Listening on " << host_ << ":" << port_ 
              << " (Thread Pool: " << thread_pool_.worker_count() << " workers)" << std::endl;

    if (non_blocking) {
        accept_thread_ = std::thread(&TcpServer::accept_loop, this);
    } else {
        accept_loop();
    }

    return true;
}

void TcpServer::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    // 1. Close listen socket
    if (listen_sock_ != INVALID_SOCKET_HANDLE) {
        socket_t s = listen_sock_;
        listen_sock_ = INVALID_SOCKET_HANDLE;
        closesocket(s);
    }

    // 2. Shut down active client sockets to unblock pending recv()
    {
        std::lock_guard<std::mutex> lock(clients_mutex_);
        for (socket_t sock : active_clients_) {
            shutdown(sock, SHUTDOWN_BOTH);
            closesocket(sock);
        }
        active_clients_.clear();
        connected_clients_ = 0;
    }

    // 3. Stop accept loop thread
    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }

    // 4. Shutdown thread pool worker threads
    thread_pool_.shutdown();

    cleanup_sockets();
    std::cout << "[TcpServer] Server stopped cleanly." << std::endl;
}

void TcpServer::accept_loop() {
    while (running_) {
        fd_set read_fds;
        FD_ZERO(&read_fds);
        FD_SET(listen_sock_, &read_fds);

        timeval tv{0, 100000}; // 100ms timeout to poll running_ flag
        int sel = select(static_cast<int>(listen_sock_ + 1), &read_fds, nullptr, nullptr, &tv);

        if (!running_) {
            break;
        }

        if (sel <= 0) {
            continue; // timeout or error
        }

        sockaddr_in client_addr{};
        socklen_t addr_len = sizeof(client_addr);
        socket_t client_sock = accept(listen_sock_, (struct sockaddr*)&client_addr, &addr_len);

        if (client_sock == INVALID_SOCKET_HANDLE) {
            continue;
        }

        // Register client and submit session to ThreadPool
        {
            std::lock_guard<std::mutex> lock(clients_mutex_);
            active_clients_.insert(client_sock);
            connected_clients_++;
        }

        bool submitted = thread_pool_.submit([this, client_sock] {
            handle_client(client_sock);
        });

        if (!submitted) {
            // ThreadPool queue full (backpressure): close connection
            {
                std::lock_guard<std::mutex> lock(clients_mutex_);
                active_clients_.erase(client_sock);
                if (connected_clients_ > 0) connected_clients_--;
            }
            std::string err = "-ERR server overloaded\r\n";
            send(client_sock, err.data(), static_cast<int>(err.size()), 0);
            closesocket(client_sock);
        }
    }
}

void TcpServer::handle_client(socket_t client_sock) {
    ClientBuffer client_buf;
    char rx_buf[4096];

    while (running_) {
        fd_set read_fds;
        FD_ZERO(&read_fds);
        FD_SET(client_sock, &read_fds);

        timeval tv{0, 200000}; // 200ms timeout
        int sel = select(static_cast<int>(client_sock + 1), &read_fds, nullptr, nullptr, &tv);

        if (!running_) {
            break;
        }

        if (sel < 0) {
            break; // Socket error
        }

        if (sel == 0) {
            continue; // Timeout, re-check running_
        }

        int bytes = recv(client_sock, rx_buf, sizeof(rx_buf), 0);
        if (bytes <= 0) {
            // Disconnected or closed
            break;
        }

        client_buf.append(rx_buf, static_cast<size_t>(bytes));
        auto results = client_buf.parse_next_commands();

        for (const auto& res : results) {
            std::string tx_payload;
            if (res.status == ParseStatus::SUCCESS && res.command.has_value()) {
                Response resp = CommandRouter::execute(*res.command, engine_, aof_, connected_clients_.load());
                tx_payload = resp.serialize();
            } else if (res.status == ParseStatus::SYNTAX_ERROR) {
                Response resp = Response::error(res.error_message);
                tx_payload = resp.serialize();
            }

            if (!tx_payload.empty()) {
                int total_sent = 0;
                int to_send = static_cast<int>(tx_payload.size());
                while (total_sent < to_send && running_) {
                    int sent = send(client_sock, tx_payload.data() + total_sent, to_send - total_sent, 0);
                    if (sent <= 0) {
                        break;
                    }
                    total_sent += sent;
                }
            }
        }
    }

    // Cleanup client on disconnect
    {
        std::lock_guard<std::mutex> lock(clients_mutex_);
        active_clients_.erase(client_sock);
        if (connected_clients_ > 0) {
            connected_clients_--;
        }
    }

    closesocket(client_sock);
}

} // namespace kvstore
