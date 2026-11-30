#pragma once

#include "protocol.h"
#include "storage_engine.h"

#include <string>
#include <mutex>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstdio>

namespace kvstore {

enum class AofSyncPolicy {
    ALWAYS,
    EVERYSEC,
    NO
};

class AofManager {
public:
    explicit AofManager(const std::string& filepath = "appendonly.aof",
                        AofSyncPolicy policy = AofSyncPolicy::EVERYSEC);
    ~AofManager();

    // Disable copy
    AofManager(const AofManager&) = delete;
    AofManager& operator=(const AofManager&) = delete;

    // Open/initialize AOF file for appending
    bool open();
    void close();

    // Append state-mutating command
    bool append(const Command& cmd);

    // Startup recovery: Read and replay all commands
    size_t load_and_replay(StorageEngine& engine);

    // AOF Compaction (BGREWRITEAOF): Compact live keys to temp file and atomic swap
    bool rewrite(StorageEngine& engine);

    // Sync to disk based on policy
    void sync();

    // Introspection
    size_t get_file_size() const;
    AofSyncPolicy get_policy() const { return policy_; }
    std::string get_policy_string() const;
    const std::string& get_filepath() const { return filepath_; }
    bool is_open() const { return file_ != nullptr; }

    static std::string serialize_command(const Command& cmd);
    static AofSyncPolicy parse_policy(const std::string& str);

private:
    void background_sync_loop();
    void do_fsync();

    std::string filepath_;
    AofSyncPolicy policy_;
    FILE* file_{nullptr};
    mutable std::mutex aof_mutex_;

    // Background fsync thread for EVERYSEC
    std::atomic<bool> sync_running_{false};
    std::thread sync_thread_;
    std::condition_variable sync_cv_;
    std::mutex sync_cv_mutex_;
};

} // namespace kvstore
