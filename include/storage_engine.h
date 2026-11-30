#pragma once

#include <string>
#include <list>
#include <unordered_map>
#include <optional>
#include <chrono>
#include <mutex>
#include <thread>
#include <atomic>
#include <condition_variable>
#include <vector>
#include <cstdint>
#include <cstddef>

namespace kvstore {

struct CacheEntry {
    std::string key;
    std::string value;
    std::optional<std::chrono::steady_clock::time_point> expires_at;
};

struct EngineStats {
    size_t current_bytes{0};
    size_t max_bytes{0};
    size_t key_count{0};
    uint64_t total_commands{0};
    uint64_t hits{0};
    uint64_t misses{0};
    uint64_t evictions{0};
    uint64_t expired_passive{0};
    uint64_t expired_active{0};

    double get_hit_ratio() const {
        uint64_t total = hits + misses;
        return (total == 0) ? 0.0 : static_cast<double>(hits) / static_cast<double>(total);
    }
};

struct AofSnapshotEntry {
    std::string key;
    std::string value;
    std::optional<int64_t> expires_at_epoch_ms;
};

class StorageEngine {
public:
    explicit StorageEngine(size_t max_bytes, 
                           bool start_active_expiry = true,
                           std::chrono::milliseconds active_expiry_interval = std::chrono::milliseconds(100),
                           size_t active_expiry_sample_size = 20);
    ~StorageEngine();

    // Disable copy
    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;

    // Core operations
    bool set(const std::string& key, const std::string& value, std::optional<int64_t> ttl_seconds = std::nullopt);
    std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    bool expire(const std::string& key, int64_t seconds);
    bool expireat(const std::string& key, int64_t epoch_sec);
    bool pexpireat(const std::string& key, int64_t epoch_ms);
    int64_t ttl(const std::string& key);
    int64_t pttl(const std::string& key);
    std::vector<std::string> keys();
    void clear();

    // Snapshot for AOF compaction
    std::vector<AofSnapshotEntry> get_snapshot_for_aof();

    // Command telemetry
    void increment_commands();

    // Active expiration sampling (can be called manually or by background worker)
    size_t purge_expired(size_t sample_size);

    // Background worker control
    void start_active_expiry();
    void stop_active_expiry();

    // Introspection & Metrics
    EngineStats get_stats() const;
    size_t get_current_bytes() const;
    size_t get_max_bytes() const;
    size_t size() const;
    bool contains(const std::string& key);

    // Helpers
    static size_t calculate_entry_bytes(const std::string& key, const std::string& value);

private:
    bool is_expired(const std::optional<std::chrono::steady_clock::time_point>& expires_at,
                    std::chrono::steady_clock::time_point now) const;
    void erase_entry(std::list<CacheEntry>::iterator it);
    void active_expiry_loop();

    const size_t max_bytes_;
    size_t current_bytes_{0};

    // Primary data structures
    std::list<CacheEntry> lru_list_;
    std::unordered_map<std::string, std::list<CacheEntry>::iterator> index_;

    // Concurrency control
    mutable std::mutex mutex_;

    // Active expiration thread state
    std::atomic<bool> active_expiry_running_{false};
    std::thread active_expiry_thread_;
    std::condition_variable active_expiry_cv_;
    std::mutex active_expiry_cv_mutex_;
    std::chrono::milliseconds active_expiry_interval_;
    size_t active_expiry_sample_size_;

    // Statistics
    EngineStats stats_;
};

} // namespace kvstore
