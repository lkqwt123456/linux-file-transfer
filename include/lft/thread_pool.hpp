#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace lft {

class ThreadPool {
public:
    ThreadPool(std::size_t threads, std::size_t capacity);
    ~ThreadPool();
    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;
    // 不等待队列出现空位；仅短暂获取队列互斥锁。
    bool try_submit(std::function<void()> task);
    void stop() noexcept; // 拒绝新任务；已接受任务继续排空。
    void join();          // 仅由池外管理线程调用。
    std::size_t caught_exceptions() const noexcept { return exceptions_.load(); }
private:
    void work() noexcept;
    const std::size_t capacity_;
    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<std::function<void()>> queue_;
    bool stopping_ = false;
    std::vector<std::thread> workers_;
    std::atomic<std::size_t> exceptions_{0};
};

} // namespace lft
