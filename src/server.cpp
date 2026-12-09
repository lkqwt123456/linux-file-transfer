#include "lft/connection.hpp"
#include "lft/net.hpp"
#include "lft/thread_pool.hpp"

#include <sys/epoll.h>
#include <sys/signalfd.h>
#include <sys/socket.h>
#include <pthread.h>
#include <signal.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <deque>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>

namespace lft {
namespace {
constexpr std::uint64_t kListenId = 0;
constexpr std::uint64_t kSignalId = 1;

[[noreturn]] void system_failure(const char* message) {
    throw std::system_error(errno, std::generic_category(), message);
}

struct Options {
    std::uint16_t port = 9000;
    std::string root;
    std::size_t threads = 4, capacity = 128, max_connections = 1024;
    int send_buffer = 0;
    bool inline_mode = false;
};

std::uint64_t number(const std::string& text, std::uint64_t maximum) {
    if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos)
        throw std::invalid_argument("expected positive integer");
    const auto value = std::stoull(text);
    if (value == 0 || value > maximum) throw std::invalid_argument("option out of range");
    return value;
}

Options parse_options(int argc, char** argv) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const std::string flag = argv[i];
        if (flag == "--inline") { options.inline_mode = true; continue; }
        if (i + 1 >= argc) throw std::invalid_argument("missing option value");
        const std::string value = argv[++i];
        if (flag == "--root") options.root = value;
        else if (flag == "--port") options.port = static_cast<std::uint16_t>(number(value, 65535));
        else if (flag == "--threads") options.threads = static_cast<std::size_t>(number(value, 64));
        else if (flag == "--queue-capacity") options.capacity = static_cast<std::size_t>(number(value, 65536));
        else if (flag == "--max-connections") options.max_connections = static_cast<std::size_t>(number(value, 65536));
        else if (flag == "--socket-send-buffer") options.send_buffer = static_cast<int>(number(value, 1024 * 1024));
        else throw std::invalid_argument("unknown server option: " + flag);
    }
    if (options.root.empty()) throw std::invalid_argument("--root is required (directory must exist)");
    return options;
}

// 必须先构造这个对象，再启动工作线程；它们继承屏蔽，信号仅由 signalfd 读取。
class SignalMask {
public:
    SignalMask() {
        if (::sigemptyset(&set_) != 0 || ::sigaddset(&set_, SIGINT) != 0 || ::sigaddset(&set_, SIGTERM) != 0)
            system_failure("signal set");
        const int error = ::pthread_sigmask(SIG_BLOCK, &set_, &old_);
        if (error != 0) throw std::system_error(error, std::generic_category(), "pthread_sigmask");
    }
    ~SignalMask() { (void)::pthread_sigmask(SIG_SETMASK, &old_, nullptr); }
    const sigset_t* set() const noexcept { return &set_; }
private:
    sigset_t set_{};
    sigset_t old_{};
};

class Server {
public:
    Server(Options options, const sigset_t* signals)
        : options_(std::move(options)), root_(open_root(options_.root)),
          listener_(listen_tcp(options_.port, true)),
          epoll_(::epoll_create1(EPOLL_CLOEXEC)),
          signals_(::signalfd(-1, signals, SFD_CLOEXEC | SFD_NONBLOCK)) {
        if (!epoll_ || !signals_) system_failure("epoll_create1/signalfd");
        add(listener_.get(), kListenId, EPOLLIN);
        add(signals_.get(), kSignalId, EPOLLIN);
        if (!options_.inline_mode) pool_ = std::make_unique<ThreadPool>(options_.threads, options_.capacity);
    }
    ~Server() { shutdown(); }

    void run() {
        std::cout << "READY port=" << options_.port << " mode="
                  << (options_.inline_mode ? "inline-epoll" : "thread-pool") << std::endl;
        std::array<epoll_event, 64> events{};
        while (!stopping_.load()) {
            const int count = ::epoll_wait(epoll_.get(), events.data(), static_cast<int>(events.size()),
                                           inline_ready_.empty() ? -1 : 0);
            if (count < 0) {
                if (errno == EINTR) continue;
                system_failure("epoll_wait");
            }
            // 同一批次先处理停止信号，避免信号事件之后继续 accept/分发。
            bool stop = false;
            for (int i = 0; i < count; ++i) {
                if (events[static_cast<std::size_t>(i)].data.u64 == kSignalId) { stop = true; break; }
            }
            if (stop) { consume_signal(); break; }
            for (int i = 0; i < count && !stopping_.load(); ++i) {
                const auto& event = events[static_cast<std::size_t>(i)];
                if (event.data.u64 == kListenId) accept_ready();
                else dispatch(event.data.u64, event.events);
            }
            if (!inline_ready_.empty()) {
                auto task = std::move(inline_ready_.front());
                inline_ready_.pop_front();
                process(task.first, task.second);
            }
        }
        shutdown();
        std::cerr << "stats accepted=" << stats_.accepted.load()
                  << " tasks=" << stats_.tasks.load()
                  << " queue_rejected=" << stats_.queue_rejected.load()
                  << " send_eagain=" << stats_.send_eagain.load()
                  << " recv_eagain=" << stats_.recv_eagain.load()
                  << " short_sends=" << stats_.short_sends.load() << '\n';
    }
private:
    void add(int fd, std::uint64_t id, std::uint32_t mask) {
        epoll_event event{};
        event.data.u64 = id;
        event.events = mask;
        if (::epoll_ctl(epoll_.get(), EPOLL_CTL_ADD, fd, &event) != 0) system_failure("epoll ADD");
    }

    void consume_signal() {
        signalfd_siginfo info{};
        for (;;) {
            const auto count = ::read(signals_.get(), &info, sizeof(info));
            if (count == static_cast<ssize_t>(sizeof(info))) continue;
            if (count < 0 && errno == EINTR) continue;
            if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
            if (count < 0) system_failure("read signalfd");
            throw std::runtime_error("short signalfd read");
        }
    }

    void accept_ready() {
        for (unsigned i = 0; i < 64; ++i) {
            UniqueFd socket(::accept4(listener_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC));
            if (!socket) {
                if (errno == EINTR) { --i; continue; }
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                // accept 的瞬时错误不影响已经存在的连接。
                std::cerr << "accept failed errno=" << errno << '\n';
                return;
            }
            ++stats_.accepted;
            try {
                if (options_.send_buffer != 0 &&
                    ::setsockopt(socket.get(), SOL_SOCKET, SO_SNDBUF, &options_.send_buffer, sizeof(int)) != 0)
                    system_failure("SO_SNDBUF");
                std::lock_guard<std::mutex> lock(registry_mutex_);
                if (stopping_.load() || connections_.size() >= options_.max_connections ||
                    next_id_ == std::numeric_limits<std::uint64_t>::max()) continue;
                const auto id = next_id_++;
                auto connection = std::make_shared<Connection>(std::move(socket), id, root_.get(), stats_);
                connections_.emplace(id, connection);
                try { add(connection->fd(), id, EPOLLIN | EPOLLRDHUP | EPOLLONESHOT); }
                catch (...) { connections_.erase(id); throw; }
            } catch (const std::exception& error) {
                std::cerr << "reject accept: " << error.what() << '\n';
            }
        }
    }

    // registry_mutex_ 已持有；取队列的线程先释放队列锁才会获取 registry 锁。
    bool submit_locked(const std::shared_ptr<Connection>& connection, std::uint32_t events) {
        connection->ownership = Ownership::Scheduled;
        try {
            if (pool_->try_submit([this, connection, events] { process(connection, events); })) return true;
        } catch (...) { /* 分配失败与队列满统一按明确拒绝处理。 */ }
        ++stats_.queue_rejected;
        return false;
    }

    void remove_locked(const std::shared_ptr<Connection>& connection) noexcept {
        connection->ownership = Ownership::Closing;
        // Socket 仍归 UniqueFd 所有；这里只注销。忽略已自动移除的情况。
        if (::epoll_ctl(epoll_.get(), EPOLL_CTL_DEL, connection->fd(), nullptr) != 0 &&
            errno != ENOENT && errno != EBADF)
            std::cerr << "epoll DEL failed errno=" << errno << '\n';
        connections_.erase(connection->id);
    }

    void dispatch(std::uint64_t id, std::uint32_t events) {
        std::shared_ptr<Connection> connection;
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            const auto found = connections_.find(id);
            if (found == connections_.end() || found->second->ownership != Ownership::Armed || stopping_.load())
                return; // 旧 ID 或已经交接的事件不能再认领。
            connection = found->second;
            if (pool_) {
                if (!submit_locked(connection, events)) remove_locked(connection);
                return;
            }
            connection->ownership = Ownership::Scheduled;
            inline_ready_.emplace_back(connection, events);
        }
        // inline 也只执行受限一轮，续任务回到 reactor 轮转而不是内层无限循环。
    }

    void process(const std::shared_ptr<Connection>& connection, std::uint32_t events) noexcept {
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(registry_mutex_);
                if (stopping_.load()) { remove_locked(connection); return; }
                if (connection->ownership != Ownership::Scheduled) return;
                connection->ownership = Ownership::Running;
            }
            ++stats_.tasks;
            TurnResult result{TurnAction::Close, 0};
            try { result = connection->run_turn(events); }
            catch (const TransferError& error) { result = connection->fail(error.code(), error.what()); }
            catch (const ProtocolError& error) { result = connection->fail(ErrorCode::InvalidRequest, error.what()); }
            catch (const std::system_error&) { result = {TurnAction::Close, 0}; }
            catch (const std::exception&) { result = connection->fail(ErrorCode::InternalError, "connection task failed"); }
            catch (...) { result = {TurnAction::Close, 0}; }

            std::lock_guard<std::mutex> lock(registry_mutex_);
            if (stopping_.load() || result.action == TurnAction::Close) {
                remove_locked(connection);
                return;
            }
            if (result.action == TurnAction::Continue) {
                if (pool_) {
                    if (!submit_locked(connection, 0)) remove_locked(connection);
                    return; // 交接后不再访问协议、缓冲、文件等业务状态。
                }
                connection->ownership = Ownership::Scheduled;
                try { inline_ready_.emplace_back(connection, 0); }
                catch (...) { remove_locked(connection); }
                return;
            }
            epoll_event event{};
            event.data.u64 = connection->id;
            event.events = result.interests;
            connection->ownership = Ownership::Armed;
            if (::epoll_ctl(epoll_.get(), EPOLL_CTL_MOD, connection->fd(), &event) != 0)
                remove_locked(connection);
            return; // MOD 和交接标记在同锁内；解锁后仅允许 shared_ptr 引用计数操作。
        }
    }

    void shutdown() noexcept {
        {
            std::lock_guard<std::mutex> lock(registry_mutex_);
            stopping_.store(true);
        }
        // 不抢关工作线程正在使用的 Socket/文件；让当前受限一轮结束再 join。
        if (pool_) { pool_->stop(); pool_->join(); }
        std::lock_guard<std::mutex> lock(registry_mutex_);
        inline_ready_.clear();
        connections_.clear();
    }

    Options options_;
    UniqueFd root_, listener_, epoll_, signals_;
    NetworkStats stats_;
    std::mutex registry_mutex_;
    std::unordered_map<std::uint64_t, std::shared_ptr<Connection>> connections_;
    std::deque<std::pair<std::shared_ptr<Connection>, std::uint32_t>> inline_ready_;
    std::uint64_t next_id_ = 2;
    std::atomic<bool> stopping_{false};
    std::unique_ptr<ThreadPool> pool_; // 声明最后，析构先于 epoll/root。
};
} // namespace
} // namespace lft

int main(int argc, char** argv) {
    try {
        auto options = lft::parse_options(argc, argv);
        lft::SignalMask signals;
        lft::Server server(std::move(options), signals.set());
        server.run();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "server: " << error.what() << '\n'
                  << "usage: server --root DIR [--port 9000] [--threads 4] [--queue-capacity 128]\n"
                  << "       [--max-connections 1024] [--socket-send-buffer BYTES] [--inline]\n";
        return 1;
    }
}
