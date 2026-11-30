#pragma once

#include <vector>
#include <queue>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <atomic>
#include <chrono>

namespace kvstore {

class ThreadPool {
public:
    using Task = std::function<void()>;

    explicit ThreadPool(size_t num_threads = 4, size_t max_queue_size = 1024)
        : max_queue_size_(max_queue_size > 0 ? max_queue_size : 1024),
          stop_(false),
          active_workers_(0) {
        if (num_threads == 0) {
            num_threads = 2;
        }
        workers_.reserve(num_threads);
        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back(&ThreadPool::worker_loop, this);
        }
    }

    ~ThreadPool() {
        shutdown();
    }

    // Disable copy/move
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // Submit a task with backpressure (blocks if queue is full until space or timeout)
    bool submit(Task task, std::chrono::milliseconds timeout = std::chrono::milliseconds(500)) {
        std::unique_lock<std::mutex> lock(queue_mutex_);
        if (stop_) {
            return false;
        }

        if (timeout == std::chrono::milliseconds::zero()) {
            if (tasks_.size() >= max_queue_size_) {
                return false;
            }
        } else {
            bool space_available = cv_not_full_.wait_for(lock, timeout, [this] {
                return stop_ || tasks_.size() < max_queue_size_;
            });
            if (!space_available || stop_) {
                return false;
            }
        }

        tasks_.push(std::move(task));
        cv_not_empty_.notify_one();
        return true;
    }

    void shutdown() {
        {
            std::unique_lock<std::mutex> lock(queue_mutex_);
            if (stop_) {
                return;
            }
            stop_ = true;
        }

        cv_not_empty_.notify_all();
        cv_not_full_.notify_all();

        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
    }

    size_t worker_count() const {
        return workers_.size();
    }

    size_t queued_tasks() const {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        return tasks_.size();
    }

    size_t active_workers() const {
        return active_workers_.load();
    }

    bool is_stopped() const {
        return stop_.load();
    }

private:
    void worker_loop() {
        while (true) {
            Task task;
            {
                std::unique_lock<std::mutex> lock(queue_mutex_);
                cv_not_empty_.wait(lock, [this] {
                    return stop_ || !tasks_.empty();
                });

                if (stop_ && tasks_.empty()) {
                    return;
                }

                task = std::move(tasks_.front());
                tasks_.pop();
                cv_not_full_.notify_one();
            }

            active_workers_++;
            try {
                task();
            } catch (...) {
                // Catch any unhandled exceptions to prevent thread termination
            }
            active_workers_--;
        }
    }

    std::vector<std::thread> workers_;
    std::queue<Task> tasks_;
    const size_t max_queue_size_;

    mutable std::mutex queue_mutex_;
    std::condition_variable cv_not_empty_;
    std::condition_variable cv_not_full_;

    std::atomic<bool> stop_;
    std::atomic<size_t> active_workers_;
};

} // namespace kvstore
