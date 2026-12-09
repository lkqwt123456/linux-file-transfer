#include "lft/thread_pool.hpp"

#include <stdexcept>
#include <utility>

namespace lft {

ThreadPool::ThreadPool(std::size_t threads, std::size_t capacity) : capacity_(capacity) {
    if (threads == 0 || capacity == 0) throw std::invalid_argument("zero pool size/capacity");
    workers_.reserve(threads);
    try {
        for (std::size_t i = 0; i < threads; ++i) workers_.emplace_back([this] { work(); });
    } catch (...) {
        stop();
        join();
        throw;
    }
}

ThreadPool::~ThreadPool() { stop(); join(); }

bool ThreadPool::try_submit(std::function<void()> task) {
    if (!task) throw std::invalid_argument("empty task");
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_ || queue_.size() >= capacity_) return false;
        queue_.push_back(std::move(task));
    }
    ready_.notify_one();
    return true;
}

void ThreadPool::stop() noexcept {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    ready_.notify_all();
}

void ThreadPool::join() {
    for (auto& worker : workers_) if (worker.joinable()) worker.join();
}

void ThreadPool::work() noexcept {
    for (;;) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            ready_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
            if (queue_.empty()) return; // 谓词保证此时已经 stop。
            task = std::move(queue_.front());
            queue_.pop_front();
        }
        // 不持队列锁执行任务，也不让未捕获异常终止整个进程。
        try { task(); } catch (...) { ++exceptions_; }
    }
}

} // namespace lft
