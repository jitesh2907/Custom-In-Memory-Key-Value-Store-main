#include "aof.h"
#include "command_router.h"

#include <iostream>
#include <algorithm>
#include <filesystem>
#include <system_error>

#ifdef _WIN32
#include <windows.h>
#include <io.h>
#define fsync_file(fd) _commit(fd)
#define get_fileno _fileno
#else
#include <unistd.h>
#define fsync_file(fd) fsync(fd)
#define get_fileno fileno
#endif

namespace kvstore {

AofManager::AofManager(const std::string& filepath, AofSyncPolicy policy)
    : filepath_(filepath), policy_(policy) {
}

AofManager::~AofManager() {
    close();
}

AofSyncPolicy AofManager::parse_policy(const std::string& str) {
    std::string s = str;
    std::transform(s.begin(), s.end(), s.begin(), ::tolower);
    if (s == "always") return AofSyncPolicy::ALWAYS;
    if (s == "no") return AofSyncPolicy::NO;
    return AofSyncPolicy::EVERYSEC;
}

std::string AofManager::get_policy_string() const {
    switch (policy_) {
        case AofSyncPolicy::ALWAYS: return "always";
        case AofSyncPolicy::EVERYSEC: return "everysec";
        case AofSyncPolicy::NO: return "no";
    }
    return "everysec";
}

std::string AofManager::serialize_command(const Command& cmd) {
    std::vector<std::string> tokens;
    tokens.reserve(cmd.args.size() + 1);
    tokens.push_back(cmd.name);
    tokens.insert(tokens.end(), cmd.args.begin(), cmd.args.end());

    std::string out = "*" + std::to_string(tokens.size()) + "\r\n";
    for (const auto& token : tokens) {
        out += "$" + std::to_string(token.size()) + "\r\n" + token + "\r\n";
    }
    return out;
}

bool AofManager::open() {
    std::lock_guard<std::mutex> lock(aof_mutex_);
    if (file_) {
        return true;
    }

    file_ = std::fopen(filepath_.c_str(), "ab");
    if (!file_) {
        std::cerr << "[AOF] Failed to open AOF file: " << filepath_ << std::endl;
        return false;
    }

    if (policy_ == AofSyncPolicy::EVERYSEC && !sync_running_.exchange(true)) {
        sync_thread_ = std::thread(&AofManager::background_sync_loop, this);
    }

    return true;
}

void AofManager::close() {
    if (sync_running_.exchange(false)) {
        {
            std::lock_guard<std::mutex> lock(sync_cv_mutex_);
            sync_cv_.notify_all();
        }
        if (sync_thread_.joinable()) {
            sync_thread_.join();
        }
    }

    std::lock_guard<std::mutex> lock(aof_mutex_);
    if (file_) {
        std::fflush(file_);
        do_fsync();
        std::fclose(file_);
        file_ = nullptr;
    }
}

void AofManager::do_fsync() {
    if (file_) {
        fsync_file(get_fileno(file_));
    }
}

void AofManager::sync() {
    std::lock_guard<std::mutex> lock(aof_mutex_);
    if (file_) {
        std::fflush(file_);
        do_fsync();
    }
}

bool AofManager::append(const Command& cmd) {
    std::string payload = serialize_command(cmd);

    std::lock_guard<std::mutex> lock(aof_mutex_);
    if (!file_) {
        return false;
    }

    size_t written = std::fwrite(payload.data(), 1, payload.size(), file_);
    if (written != payload.size()) {
        std::cerr << "[AOF] Error writing to AOF file." << std::endl;
        return false;
    }

    if (policy_ == AofSyncPolicy::ALWAYS) {
        std::fflush(file_);
        do_fsync();
    } else if (policy_ == AofSyncPolicy::EVERYSEC) {
        std::fflush(file_); // Flush C buffer into OS page cache
    }

    return true;
}

void AofManager::background_sync_loop() {
    while (sync_running_) {
        {
            std::unique_lock<std::mutex> lock(sync_cv_mutex_);
            sync_cv_.wait_for(lock, std::chrono::seconds(1), [this] {
                return !sync_running_.load();
            });
        }
        if (!sync_running_) {
            break;
        }

        std::lock_guard<std::mutex> lock(aof_mutex_);
        if (file_) {
            do_fsync();
        }
    }
}

size_t AofManager::load_and_replay(StorageEngine& engine) {
    std::lock_guard<std::mutex> lock(aof_mutex_);
    if (file_) {
        std::fflush(file_);
        std::fclose(file_);
        file_ = nullptr;
    }

    FILE* rf = std::fopen(filepath_.c_str(), "rb");
    if (!rf) {
        // File does not exist yet; nothing to replay
        file_ = std::fopen(filepath_.c_str(), "ab");
        return 0;
    }

    ClientBuffer replay_buffer;
    char chunk[8192];
    size_t replayed = 0;

    while (!std::feof(rf)) {
        size_t n = std::fread(chunk, 1, sizeof(chunk), rf);
        if (n > 0) {
            replay_buffer.append(chunk, n);
            auto commands = replay_buffer.parse_next_commands();
            for (const auto& res : commands) {
                if (res.status == ParseStatus::SUCCESS && res.command.has_value()) {
                    // Replay with AOF logging disabled
                    CommandRouter::execute(*res.command, engine, nullptr);
                    replayed++;
                }
            }
        }
    }

    std::fclose(rf);

    // Re-open in append mode
    file_ = std::fopen(filepath_.c_str(), "ab");
    return replayed;
}

bool AofManager::rewrite(StorageEngine& engine) {
    std::lock_guard<std::mutex> lock(aof_mutex_);

    std::string temp_path = filepath_ + ".temp";
    FILE* tf = std::fopen(temp_path.c_str(), "wb");
    if (!tf) {
        std::cerr << "[AOF] Failed to open temp AOF file for rewrite: " << temp_path << std::endl;
        return false;
    }

    auto snapshot = engine.get_snapshot_for_aof();
    for (const auto& entry : snapshot) {
        // Write SET key val
        Command set_cmd{"SET", {entry.key, entry.value}};
        std::string set_str = serialize_command(set_cmd);
        std::fwrite(set_str.data(), 1, set_str.size(), tf);

        // If TTL exists, write PEXPIREAT key <ms>
        if (entry.expires_at_epoch_ms.has_value()) {
            Command exp_cmd{"PEXPIREAT", {entry.key, std::to_string(*entry.expires_at_epoch_ms)}};
            std::string exp_str = serialize_command(exp_cmd);
            std::fwrite(exp_str.data(), 1, exp_str.size(), tf);
        }
    }

    std::fflush(tf);
    fsync_file(get_fileno(tf));
    std::fclose(tf);

    // Close active file before replacing
    if (file_) {
        std::fflush(file_);
        std::fclose(file_);
        file_ = nullptr;
    }

    // Atomic replacement
#ifdef _WIN32
    if (!MoveFileExA(temp_path.c_str(), filepath_.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH)) {
        std::error_code ec;
        std::filesystem::rename(temp_path, filepath_, ec);
        if (ec) {
            std::cerr << "[AOF] Atomic rename failed: " << ec.message() << std::endl;
            return false;
        }
    }
#else
    std::error_code ec;
    std::filesystem::rename(temp_path, filepath_, ec);
    if (ec) {
        std::cerr << "[AOF] Atomic rename failed: " << ec.message() << std::endl;
        return false;
    }
#endif

    // Re-open active file
    file_ = std::fopen(filepath_.c_str(), "ab");
    return (file_ != nullptr);
}

size_t AofManager::get_file_size() const {
    std::error_code ec;
    auto s = std::filesystem::file_size(filepath_, ec);
    return ec ? 0 : s;
}

} // namespace kvstore
