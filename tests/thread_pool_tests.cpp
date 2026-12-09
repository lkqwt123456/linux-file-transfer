#include "lft/thread_pool.hpp"

#include <atomic>
#include <chrono>
#include <iostream>
#include <stdexcept>

namespace {
void check(bool ok, const char* message) { if (!ok) throw std::runtime_error(message); }
}

int main() {
    using namespace std::chrono_literals;
    try {
        lft::ThreadPool pool(1, 1);
        std::mutex mutex;
        std::condition_variable condition;
        bool started = false;
        bool release = false;
        std::atomic<int> completed{0};
        check(pool.try_submit([&] {
            std::unique_lock<std::mutex> lock(mutex);
            started = true;
            condition.notify_all();
            condition.wait(lock, [&] { return release; });
            ++completed;
        }), "first submit");
        bool saw_started;
        {
            std::unique_lock<std::mutex> lock(mutex);
            saw_started = condition.wait_for(lock, 5s, [&] { return started; });
        }
        // Always release the blocked task before an assertion can unwind the pool.
        const bool second = pool.try_submit([&] { ++completed; throw std::runtime_error("expected"); });
        const bool rejected = !pool.try_submit([] {});
        pool.stop();
        const bool stop_rejected = !pool.try_submit([] {});
        {
            std::lock_guard<std::mutex> lock(mutex);
            release = true;
        }
        condition.notify_all();
        pool.join();
        check(saw_started, "worker start timeout");
        check(second && rejected, "bounded queue did not reject immediately");
        check(stop_rejected, "stop accepts tasks");
        check(completed == 2 && pool.caught_exceptions() == 1, "drain/exception boundary");
        std::cout << "[PASS] deterministic queue-full rejection, stop, drain, exception, join\n";

        std::atomic<int> count{0};
        {
            lft::ThreadPool many(4, 128);
            for (int i = 0; i < 100; ++i) check(many.try_submit([&] { ++count; }), "submit 100");
        }
        check(count == 100, "destructor failed to drain");
        std::cout << "[PASS] fixed workers and destructor drain\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
