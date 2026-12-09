#pragma once

#include "lft/protocol.hpp"
#include "lft/unique_fd.hpp"

#include <dirent.h>

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>

namespace lft {

class TransferError : public std::runtime_error {
public:
    TransferError(ErrorCode code, std::string message);
    ErrorCode code() const noexcept;
private:
    ErrorCode code_;
};

UniqueFd open_root(const std::string& path);

struct OpenFile {
    UniqueFd fd;
    std::uint64_t size;
};

std::uint64_t regular_file_size(int fd);
OpenFile open_regular_at(int rootfd, const std::string& name);
Bytes read_file_chunk(int fd, std::size_t desired);
void write_file_all(int fd, const std::uint8_t* data, std::size_t size);

class TempFile {
public:
    TempFile(int rootfd, const std::string& final_name);
    ~TempFile() noexcept;
    TempFile(const TempFile&) = delete;
    TempFile& operator=(const TempFile&) = delete;
    TempFile(TempFile&& other) noexcept;
    TempFile& operator=(TempFile&& other) noexcept;

    int fd() const noexcept;
    // 成功后 fd() == -1；失败也不能重试 commit，临时项会尽力清理。
    void commit();
private:
    void cleanup() noexcept;
    UniqueFd root_;
    UniqueFd file_;
    std::string final_name_;
    std::string temp_name_;
    bool active_ = false;
};

enum class ScanState { Entry, Yield, End };
struct ScanResult {
    ScanState state;
    NamedFile file;
};

class DirectoryCursor {
public:
    explicit DirectoryCursor(int rootfd);
    ~DirectoryCursor() noexcept;
    DirectoryCursor(const DirectoryCursor&) = delete;
    DirectoryCursor& operator=(const DirectoryCursor&) = delete;
    DirectoryCursor(DirectoryCursor&&) = delete;
    DirectoryCursor& operator=(DirectoryCursor&&) = delete;

    // budget 含被跳过的条目；总扫描上限 10000（包括 . 与 ..）。
    ScanResult next(std::size_t budget = 128);
private:
    DIR* directory_ = nullptr;
    std::size_t scanned_ = 0;
};

} // namespace lft
