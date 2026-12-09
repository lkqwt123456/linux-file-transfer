#include "lft/storage.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <cstdio>
#include <limits>
#include <utility>

namespace lft {
namespace {

ErrorCode error_code(int error) noexcept {
    switch (error) {
    case ENOENT: return ErrorCode::NotFound;
    case EEXIST: return ErrorCode::AlreadyExists;
    case EACCES: case EPERM: return ErrorCode::PermissionDenied;
    case EMFILE: case ENFILE: case ENOSPC: case EDQUOT: case ENOMEM:
        return ErrorCode::ResourceLimit;
    case ELOOP: case ENOTDIR: case ENAMETOOLONG:
        return ErrorCode::InvalidRequest;
    default: return ErrorCode::IoError;
    }
}

[[noreturn]] void fail(const char* operation, int error) {
    throw TransferError(error_code(error),
                        std::string(operation) + ": " + std::strerror(error));
}

void require_name(const std::string& name) {
    if (!valid_filename(name))
        throw TransferError(ErrorCode::InvalidRequest, "invalid filename");
}

std::uint64_t checked_size(const struct stat& status) {
    if (!S_ISREG(status.st_mode))
        throw TransferError(ErrorCode::InvalidRequest, "not a regular file");
    if (status.st_size < 0)
        throw TransferError(ErrorCode::IoError, "negative regular file size");
    return static_cast<std::uint64_t>(status.st_size);
}

int unlink_temp(int rootfd, const std::string& name) noexcept {
    int result;
    do { result = ::unlinkat(rootfd, name.c_str(), 0); }
    while (result < 0 && errno == EINTR);
    return result;
}

} // namespace

TransferError::TransferError(ErrorCode code, std::string message)
    : std::runtime_error(std::move(message)), code_(code) {}

ErrorCode TransferError::code() const noexcept { return code_; }

UniqueFd open_root(const std::string& path) {
    if (path.find('\0') != std::string::npos)
        throw TransferError(ErrorCode::InvalidRequest, "root path contains NUL");
    int fd;
    do { fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); }
    while (fd < 0 && errno == EINTR);
    if (fd < 0) fail("open root directory", errno);
    return UniqueFd(fd);
}

std::uint64_t regular_file_size(int fd) {
    struct stat status {};
    int result;
    do { result = ::fstat(fd, &status); } while (result < 0 && errno == EINTR);
    if (result < 0) fail("fstat file", errno);
    return checked_size(status);
}

OpenFile open_regular_at(int rootfd, const std::string& name) {
    require_name(name);
    int raw;
    // NONBLOCK 防止在 fstat 判定前因 FIFO 打开而阻塞；NOFOLLOW 拒绝符号链接。
    do { raw = ::openat(rootfd, name.c_str(),
                        O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC); }
    while (raw < 0 && errno == EINTR);
    if (raw < 0) fail("open regular file", errno);
    UniqueFd fd(raw);
    const auto size = regular_file_size(fd.get());
    return {std::move(fd), size};
}

Bytes read_file_chunk(int fd, std::size_t desired) {
    if (desired > kBlockSize)
        throw TransferError(ErrorCode::InvalidRequest, "file chunk exceeds 65536 bytes");
    Bytes bytes(desired);
    std::size_t done = 0;
    while (done < desired) {
        const auto count = ::read(fd, bytes.data() + done, desired - done);
        if (count < 0) {
            if (errno == EINTR) continue;
            fail("read file", errno);
        }
        if (count == 0) break; // 短读不是 EOF；只有真正读到 0 才停止。
        done += static_cast<std::size_t>(count);
    }
    bytes.resize(done);
    return bytes;
}

void write_file_all(int fd, const std::uint8_t* data, std::size_t size) {
    if (size != 0 && data == nullptr)
        throw TransferError(ErrorCode::InvalidRequest, "null file data");
    std::size_t done = 0;
    while (done < size) {
        const auto amount = std::min(size - done,
            static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        const auto count = ::write(fd, data + done, amount);
        if (count < 0) {
            if (errno == EINTR) continue;
            fail("write file", errno);
        }
        if (count == 0)
            throw TransferError(ErrorCode::IoError, "zero-length file write");
        done += static_cast<std::size_t>(count);
    }
}

TempFile::TempFile(int rootfd, const std::string& final_name)
    : final_name_(final_name) {
    require_name(final_name_);
    int duplicate;
    do { duplicate = ::fcntl(rootfd, F_DUPFD_CLOEXEC, 0); }
    while (duplicate < 0 && errno == EINTR);
    if (duplicate < 0) fail("duplicate root directory", errno);
    root_.reset(duplicate);

    struct stat status {};
    int result;
    // 预检拒绝任何已有目录项，包括悬空符号链接；发布时仍需再次原子防覆盖。
    do { result = ::fstatat(root_.get(), final_name_.c_str(), &status,
                           AT_SYMLINK_NOFOLLOW); }
    while (result < 0 && errno == EINTR);
    if (result == 0)
        throw TransferError(ErrorCode::AlreadyExists, "destination already exists");
    if (errno != ENOENT) fail("inspect destination", errno);

    static std::atomic<std::uint64_t> sequence{0};
    for (unsigned attempt = 0; attempt < 128; ++attempt) {
        const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
        temp_name_ = ".lft-" + std::to_string(::getpid()) + "-" +
                     std::to_string(tick) + "-" +
                     std::to_string(sequence.fetch_add(1, std::memory_order_relaxed));
        int raw;
        do { raw = ::openat(root_.get(), temp_name_.c_str(),
                            O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
                            0600); }
        while (raw < 0 && errno == EINTR);
        if (raw >= 0) {
            file_.reset(raw);
            active_ = true;
            return;
        }
        if (errno != EEXIST) fail("create temporary file", errno);
    }
    throw TransferError(ErrorCode::ResourceLimit, "temporary name collision limit");
}

TempFile::~TempFile() noexcept { cleanup(); }

TempFile::TempFile(TempFile&& other) noexcept
    : root_(std::move(other.root_)), file_(std::move(other.file_)),
      final_name_(std::move(other.final_name_)), temp_name_(std::move(other.temp_name_)),
      active_(other.active_) {
    other.active_ = false;
}

TempFile& TempFile::operator=(TempFile&& other) noexcept {
    if (this != &other) {
        cleanup();
        root_ = std::move(other.root_);
        file_ = std::move(other.file_);
        final_name_ = std::move(other.final_name_);
        temp_name_ = std::move(other.temp_name_);
        active_ = other.active_;
        other.active_ = false;
    }
    return *this;
}

int TempFile::fd() const noexcept { return file_.get(); }

void TempFile::cleanup() noexcept {
    const int saved = errno;
    file_.reset();
    if (active_ && root_) {
        // 析构不能抛出；文件系统拒绝删除时只能尽力清理，绝不删除最终目标。
        if (unlink_temp(root_.get(), temp_name_) == 0 || errno == ENOENT)
            active_ = false;
    }
    errno = saved;
}

void TempFile::commit() {
    if (!active_ || !file_)
        throw TransferError(ErrorCode::InvalidState, "temporary file is not writable");
    try {
        // Linux close 即使 EINTR 也已释放 fd；先解除所有权，绝不能重试 close。
        const int raw = file_.release();
        if (::close(raw) < 0) fail("close temporary file", errno);
        int result;
        do { result = ::linkat(root_.get(), temp_name_.c_str(),
                              root_.get(), final_name_.c_str(), 0); }
        while (result < 0 && errno == EINTR);
        if (result < 0) fail("publish destination without replacement", errno);
        // linkat 是发布的提交点。之后清理内部硬链接失败不能反过来
        // 宣告文件未提交；保留 active_，析构时重试，并报告清理告警。
        if (unlink_temp(root_.get(), temp_name_) < 0) {
            const int error = errno;
            (void)std::fprintf(stderr, "warning: published file; temporary unlink errno=%d\n", error);
            return;
        }
        active_ = false;
    } catch (...) {
        cleanup();
        throw;
    }
}

DirectoryCursor::DirectoryCursor(int rootfd) {
    int raw;
    // dup 会共享目录偏移；重新 openat 得到独立 open file description。
    do { raw = ::openat(rootfd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC); }
    while (raw < 0 && errno == EINTR);
    if (raw < 0) fail("open directory cursor", errno);
    UniqueFd descriptor(raw);
    directory_ = ::fdopendir(descriptor.get());
    if (!directory_) fail("fdopendir", errno);
    (void)descriptor.release();
}

DirectoryCursor::~DirectoryCursor() noexcept {
    const int saved = errno;
    if (directory_) (void)::closedir(directory_);
    errno = saved;
}

ScanResult DirectoryCursor::next(std::size_t budget) {
    if (!directory_) return {ScanState::End, {0, {}}};
    for (std::size_t i = 0; i < budget; ++i) {
        errno = 0;
        const auto* entry = ::readdir(directory_);
        if (!entry) {
            const int error = errno;
            if (error != 0) fail("readdir", error);
            DIR* closing = directory_;
            directory_ = nullptr;
            if (::closedir(closing) < 0) fail("closedir", errno);
            return {ScanState::End, {0, {}}};
        }
        if (scanned_ == 10000)
            throw TransferError(ErrorCode::ResourceLimit, "directory scan exceeds 10000 entries");
        ++scanned_;
        std::string name(entry->d_name);
        if (name.compare(0, 5, ".lft-") == 0 || !valid_filename(name)) continue;
        const int directory_fd = ::dirfd(directory_);
        if (directory_fd < 0) fail("dirfd", errno);
        struct stat status {};
        int result;
        do { result = ::fstatat(directory_fd, name.c_str(), &status,
                               AT_SYMLINK_NOFOLLOW); }
        while (result < 0 && errno == EINTR);
        if (result < 0) {
            if (errno == ENOENT) continue; // 目录不是快照，允许并发删除。
            fail("inspect directory entry", errno);
        }
        if (!S_ISREG(status.st_mode)) continue;
        return {ScanState::Entry, {checked_size(status), std::move(name)}};
    }
    return {ScanState::Yield, {0, {}}};
}

} // namespace lft
