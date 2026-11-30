#include "tcp_server.h"
#include <iostream>
#include <cstring>
#include <algorithm>

namespace kvstore {

TcpServer::TcpServer(StorageEngine& engine, int port, const std::string& host)
    : engine_(engine), port_(port), host_(host) {
}

TcpServer::~TcpServer() {
    stop();
}

bool TcpServer::init_sockets() {
#ifdef _WIN32
    WSADATA wsaData;
    int res = WSAStartup(MAKEWORD(2, 2), &wsaData);
    if (res != 0) {
        std::cerr << "WSAStartup failed with error: " << res << std::endl;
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
        std::cerr << "Failed to create socket." << std::endl;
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
        std::cerr << "Failed to bind socket on " << host_ << ":" << port_ << std::endl;
        closesocket(listen_sock_);
        listen_sock_ = INVALID_SOCKET_HANDLE;
        cleanup_sockets();
        running_ = false;
        return false;
    }

    if (listen(listen_sock_, SOMAXCONN) == SOCKET_ERROR_CODE) {
        std::cerr << "Failed to listen on socket." << std::endl;
        closesocket(listen_sock_);
        listen_sock_ = INVALID_SOCKET_HANDLE;
        cleanup_sockets();
        running_ = false;
        return false;
    }

    std::cout << "[TcpServer] Listening on " << host_ << ":" << port_ << std::endl;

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

    if (listen_sock_ != INVALID_SOCKET_HANDLE) {
        socket_t s = listen_sock_;
        listen_sock_ = INVALID_SOCKET_HANDLE;
        closesocket(s);
    }

    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }

    {
        std::lock_guard<std::mutex> lock(client_threads_mutex_);
        for (auto& th : client_threads_) {
            if (th.joinable()) {
                th.join();
            }
        }
        client_threads_.clear();
    }

    cleanup_sockets();
    std::cout << "[TcpServer] Server stopped." << std::endl;
}

void TcpServer::accept_loop() {
    while (running_) {
        sockaddr_in client_addr{};
        socklen_t addr_len = sizeof(client_addr);
        socket_t client_sock = accept(listen_sock_, (struct sockaddr*)&client_addr, &addr_len);

        if (client_sock == INVALID_SOCKET_HANDLE) {
            if (!running_) {
                break;
            }
            continue;
        }

        std::lock_guard<std::mutex> lock(client_threads_mutex_);
        // Clean up finished threads
        client_threads_.erase(
            std::remove_if(client_threads_.begin(), client_threads_.end(),
                           [](std::thread& t) {
                               if (t.joinable()) {
                                   // Keep joinable threads for now or let them finish
                                   return false;
                               }
                               return true;
                           }),
            client_threads_.end());

        client_threads_.emplace_back(&TcpServer::handle_client, this, client_sock);
    }
}

void TcpServer::handle_client(socket_t client_sock) {
    ClientBuffer client_buf;
    char rx_buf[4096];

    while (running_) {
        int bytes = recv(client_sock, rx_buf, sizeof(rx_buf), 0);
        if (bytes <= 0) {
            // Disconnected or socket closed
            break;
        }

        client_buf.append(rx_buf, static_cast<size_t>(bytes));
        auto results = client_buf.parse_next_commands();

        for (const auto& res : results) {
            std::string tx_payload;
            if (res.status == ParseStatus::SUCCESS && res.command.has_value()) {
                Response resp = CommandRouter::execute(*res.command, engine_);
                tx_payload = resp.serialize();
            } else if (res.status == ParseStatus::SYNTAX_ERROR) {
                Response resp = Response::error(res.error_message);
                tx_payload = resp.serialize();
            }

            if (!tx_payload.empty()) {
                int total_sent = 0;
                int to_send = static_cast<int>(tx_payload.size());
                while (total_sent < to_send) {
                    int sent = send(client_sock, tx_payload.data() + total_sent, to_send - total_sent, 0);
                    if (sent <= 0) {
                        break;
                    }
                    total_sent += sent;
                }
            }
        }
    }

    closesocket(client_sock);
}

} // namespace kvstore
