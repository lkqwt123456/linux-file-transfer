#pragma once

#ifndef __linux__
#error "UniqueFd requires Linux; build portable protocol tests on other hosts."
#endif

#include <cerrno>
#include <unistd.h>

namespace lft {

// Owns either a Socket or a file descriptor. No copy, one close responsibility.
// A borrowed get() result must never be closed independently.
class UniqueFd {
public:
    UniqueFd() noexcept = default;
    explicit UniqueFd(int fd) noexcept : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;
    UniqueFd(UniqueFd&& other) noexcept : fd_(other.release()) {}
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) reset(other.release());
        return *this;
    }

    int get() const noexcept { return fd_; }
    explicit operator bool() const noexcept { return fd_ >= 0; }
    int release() noexcept {
        const int old = fd_;
        fd_ = -1;
        return old;
    }
    void reset(int replacement = -1) noexcept {
        if (fd_ == replacement) return;
        const int old = fd_;
        fd_ = replacement;
        if (old >= 0) {
            const int saved_errno = errno;
            // Linux releases the descriptor even on close() EINTR. Retrying
            // could close a different descriptor reused by another thread.
            (void)::close(old);
            errno = saved_errno;
        }
    }

private:
    int fd_ = -1; // 0 is a valid descriptor.
};

} // namespace lft
