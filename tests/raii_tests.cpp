#include "lft/unique_fd.hpp"

#include <fcntl.h>
#include <sys/socket.h>

#include <cerrno>
#include <iostream>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace {
using lft::UniqueFd;

void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

UniqueFd open_file() {
    UniqueFd fd(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    check(static_cast<bool>(fd), "open /dev/null failed");
    return fd;
}

bool closed(int fd) {
    errno = 0;
    return ::fcntl(fd, F_GETFD) == -1 && errno == EBADF;
}

void moves_and_close() {
    int raw = -1;
    {
        auto first = open_file();
        raw = first.get();
        UniqueFd second(std::move(first));
        check(!first && second.get() == raw, "move constructor ownership");
        first.reset();
        check(!closed(raw), "moved-from destructor closes fd");
        auto target = open_file();
        const int replaced = target.get();
        target = std::move(second);
        check(closed(replaced) && !second && target.get() == raw, "move assignment");
        target.reset(target.get());
        check(!closed(raw), "same-fd reset");
        UniqueFd& alias = target;
        target = std::move(alias);
        check(!closed(raw), "self move");
        errno = EDOM;
        target.reset();
        check(errno == EDOM && closed(raw), "reset close and errno preservation");
        // Reuse the same number deliberately; an empty owner must not close it.
        auto reused = open_file();
        check(reused.get() == raw, "expected lowest-fd reuse in single-threaded test");
        target.reset();
        check(!closed(reused.get()), "double close after fd reuse");
    }
    check(closed(raw), "scope cleanup");
    auto owner = open_file();
    const int released = owner.release();
    check(!owner && !closed(released), "release ownership");
    UniqueFd reclaimed(released);
}

void descriptor_zero() {
    // Save/restore stdin even if an assertion throws. Keep the backup above 2.
    class RestoreStdin {
    public:
        RestoreStdin() : saved_(::fcntl(STDIN_FILENO, F_DUPFD_CLOEXEC, 3)) {
            check(saved_ || errno == EBADF, "save stdin");
        }
        ~RestoreStdin() {
            if (saved_) (void)::dup2(saved_.get(), STDIN_FILENO);
            else (void)::close(STDIN_FILENO);
        }
    private:
        UniqueFd saved_;
    } restore;
    {
        auto source = open_file();
        check(::dup2(source.get(), STDIN_FILENO) == STDIN_FILENO, "dup2 stdin");
        if (source.get() == STDIN_FILENO) (void)source.release();
        UniqueFd zero(STDIN_FILENO);
        check(static_cast<bool>(zero), "fd 0 incorrectly treated as invalid");
    }
    check(closed(STDIN_FILENO), "fd 0 not closed");
}

void socket_ownership() {
    int pair[2];
    check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0, "socketpair");
    UniqueFd left(pair[0]);
    UniqueFd right(pair[1]);
    const char sent = 'x';
    check(::send(left.get(), &sent, 1, MSG_NOSIGNAL) == 1, "socket send");
    char received = 0;
    check(::recv(right.get(), &received, 1, 0) == 1 && received == sent, "socket receive");
    left.reset();
    check(::recv(right.get(), &received, 1, 0) == 0, "peer EOF after RAII close");
}
} // namespace

int main() {
    static_assert(!std::is_copy_constructible<UniqueFd>::value, "must not copy fd");
    static_assert(!std::is_copy_assignable<UniqueFd>::value, "must not copy fd");
    static_assert(std::is_nothrow_move_constructible<UniqueFd>::value, "move must not throw");
    try {
        moves_and_close();
        std::cout << "[PASS] move/reset/release/reuse\n";
        descriptor_zero();
        std::cout << "[PASS] descriptor zero\n";
        socket_ownership();
        std::cout << "[PASS] socket descriptor ownership\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
