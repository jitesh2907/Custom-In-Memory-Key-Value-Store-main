#include "storage_engine.h"
#include <algorithm>

namespace kvstore {

StorageEngine::StorageEngine(size_t max_bytes,
                             bool start_active_expiry,
                             std::chrono::milliseconds active_expiry_interval,
                             size_t active_expiry_sample_size)
    : max_bytes_(max_bytes),
      active_expiry_interval_(active_expiry_interval),
      active_expiry_sample_size_(active_expiry_sample_size) {
    stats_.max_bytes = max_bytes_;
    if (start_active_expiry) {
        this->start_active_expiry();
    }
}

StorageEngine::~StorageEngine() {
    stop_active_expiry();
}

size_t StorageEngine::calculate_entry_bytes(const std::string& key, const std::string& value) {
    return key.size() + value.size();
}

bool StorageEngine::is_expired(const std::optional<std::chrono::steady_clock::time_point>& expires_at,
                              std::chrono::steady_clock::time_point now) const {
    if (!expires_at.has_value()) {
        return false;
    }
    return now >= *expires_at;
}

void StorageEngine::erase_entry(std::list<CacheEntry>::iterator it) {
    current_bytes_ -= calculate_entry_bytes(it->key, it->value);
    index_.erase(it->key);
    lru_list_.erase(it);
}

bool StorageEngine::set(const std::string& key, const std::string& value, std::optional<int64_t> ttl_seconds) {
    const size_t new_entry_bytes = calculate_entry_bytes(key, value);
    if (new_entry_bytes > max_bytes_) {
        // Reject single items larger than max_bytes
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);

    // If key already exists, remove it first so current_bytes is accurately decremented
    auto it = index_.find(key);
    if (it != index_.end()) {
        erase_entry(it->second);
    }

    // Evict from tail until new_entry fits
    while (current_bytes_ + new_entry_bytes > max_bytes_ && !lru_list_.empty()) {
        auto tail_it = std::prev(lru_list_.end());
        erase_entry(tail_it);
        stats_.evictions++;
    }

    // Calculate expiry timestamp if TTL provided
    std::optional<std::chrono::steady_clock::time_point> expires_at = std::nullopt;
    if (ttl_seconds.has_value()) {
        expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(*ttl_seconds);
    }

    // Insert at head (most recently used)
    lru_list_.push_front(CacheEntry{key, value, expires_at});
    index_[key] = lru_list_.begin();
    current_bytes_ += new_entry_bytes;

    return true;
}

std::optional<std::string> StorageEngine::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        stats_.misses++;
        return std::nullopt;
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    // Passive expiration check
    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        stats_.misses++;
        return std::nullopt;
    }

    // Cache hit: Move to front of LRU list (most recently used)
    lru_list_.splice(lru_list_.begin(), lru_list_, list_it);
    stats_.hits++;
    return list_it->value;
}

bool StorageEngine::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return false;
    }

    erase_entry(list_it);
    return true;
}

bool StorageEngine::expire(const std::string& key, int64_t seconds) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return false;
    }

    list_it->expires_at = now + std::chrono::seconds(seconds);
    return true;
}

bool StorageEngine::expireat(const std::string& key, int64_t epoch_sec) {
    return pexpireat(key, epoch_sec * 1000);
}

bool StorageEngine::pexpireat(const std::string& key, int64_t epoch_ms) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return false;
    }

    auto now_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    int64_t diff_ms = epoch_ms - now_epoch_ms;

    if (diff_ms <= 0) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return true;
    }

    list_it->expires_at = now + std::chrono::milliseconds(diff_ms);
    return true;
}

int64_t StorageEngine::ttl(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        return -2; // Key does not exist
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return -2; // Key expired -> does not exist
    }

    if (!list_it->expires_at.has_value()) {
        return -1; // Key exists but has no expiration
    }

    auto diff = std::chrono::duration_cast<std::chrono::seconds>(*list_it->expires_at - now).count();
    return (diff >= 0) ? diff : 0;
}

int64_t StorageEngine::pttl(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = index_.find(key);
    if (it == index_.end()) {
        return -2;
    }

    auto list_it = it->second;
    auto now = std::chrono::steady_clock::now();

    if (is_expired(list_it->expires_at, now)) {
        erase_entry(list_it);
        stats_.expired_passive++;
        return -2;
    }

    if (!list_it->expires_at.has_value()) {
        return -1;
    }

    auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(*list_it->expires_at - now).count();
    return (diff >= 0) ? diff : 0;
}

std::vector<AofSnapshotEntry> StorageEngine::get_snapshot_for_aof() {
    std::lock_guard<std::mutex> lock(mutex_);

    auto now_steady = std::chrono::steady_clock::now();
    auto now_epoch_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();

    std::vector<AofSnapshotEntry> snapshot;
    snapshot.reserve(lru_list_.size());

    for (const auto& entry : lru_list_) {
        if (is_expired(entry.expires_at, now_steady)) {
            continue;
        }

        std::optional<int64_t> expiry_epoch_ms = std::nullopt;
        if (entry.expires_at.has_value()) {
            auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(*entry.expires_at - now_steady).count();
            if (rem_ms <= 0) {
                continue;
            }
            expiry_epoch_ms = now_epoch_ms + rem_ms;
        }

        snapshot.push_back({entry.key, entry.value, expiry_epoch_ms});
    }

    return snapshot;
}

void StorageEngine::increment_commands() {
    std::lock_guard<std::mutex> lock(mutex_);
    stats_.total_commands++;
}

std::vector<std::string> StorageEngine::keys() {
    std::lock_guard<std::mutex> lock(mutex_);

    auto now = std::chrono::steady_clock::now();
    std::vector<std::string> result;
    result.reserve(lru_list_.size());

    auto it = lru_list_.begin();
    while (it != lru_list_.end()) {
        if (is_expired(it->expires_at, now)) {
            auto to_erase = it++;
            erase_entry(to_erase);
            stats_.expired_passive++;
        } else {
            result.push_back(it->key);
            ++it;
        }
    }

    return result;
}

void StorageEngine::clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    lru_list_.clear();
    index_.clear();
    current_bytes_ = 0;
}

size_t StorageEngine::purge_expired(size_t sample_size) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (lru_list_.empty() || sample_size == 0) {
        return 0;
    }

    auto now = std::chrono::steady_clock::now();
    size_t inspected = 0;
    size_t purged = 0;

    // Sample from the tail (coldest keys)
    auto it = lru_list_.end();
    while (it != lru_list_.begin() && inspected < sample_size && !lru_list_.empty()) {
        --it;
        inspected++;
        if (is_expired(it->expires_at, now)) {
            auto to_erase = it;
            bool was_begin = (to_erase == lru_list_.begin());
            it++;
            erase_entry(to_erase);
            stats_.expired_active++;
            purged++;
            if (was_begin) {
                break;
            }
        }
    }

    return purged;
}

void StorageEngine::start_active_expiry() {
    if (active_expiry_running_.exchange(true)) {
        return; // Already running
    }
    active_expiry_thread_ = std::thread(&StorageEngine::active_expiry_loop, this);
}

void StorageEngine::stop_active_expiry() {
    if (!active_expiry_running_.exchange(false)) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(active_expiry_cv_mutex_);
        active_expiry_cv_.notify_all();
    }
    if (active_expiry_thread_.joinable()) {
        active_expiry_thread_.join();
    }
}

void StorageEngine::active_expiry_loop() {
    while (active_expiry_running_) {
        {
            std::unique_lock<std::mutex> lock(active_expiry_cv_mutex_);
            active_expiry_cv_.wait_for(lock, active_expiry_interval_, [this] {
                return !active_expiry_running_.load();
            });
        }
        if (!active_expiry_running_) {
            break;
        }
        purge_expired(active_expiry_sample_size_);
    }
}

EngineStats StorageEngine::get_stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    EngineStats s = stats_;
    s.current_bytes = current_bytes_;
    s.key_count = index_.size();
    return s;
}

size_t StorageEngine::get_current_bytes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return current_bytes_;
}

size_t StorageEngine::get_max_bytes() const {
    return max_bytes_;
}

size_t StorageEngine::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return index_.size();
}

bool StorageEngine::contains(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }
    auto now = std::chrono::steady_clock::now();
    if (is_expired(it->second->expires_at, now)) {
        erase_entry(it->second);
        stats_.expired_passive++;
        return false;
    }
    return true;
}

} // namespace kvstore
