#include "lft/net.hpp"
#include "lft/storage.hpp"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <iostream>
#include <string>
#include <system_error>
#include <utility>

namespace {

constexpr std::uint64_t kMaxTransferSize = std::uint64_t{1} << 40; // 默认最多 1 TiB。
constexpr std::size_t kMaxListBytes = 4 * 1024 * 1024;
constexpr std::size_t kMaxListEntries = 10000;

// 远端诊断和文件名是不可信数据：终端控制字符必须转义后再打印。
std::string printable(const std::string& text) {
    static const char digits[] = "0123456789abcdef";
    std::string result;
    for (const char byte : text) {
        const auto value = static_cast<unsigned char>(byte);
        if (value < 0x20 || value == 0x7f || value == 0x1b) {
            result += "\\x";
            result += digits[value >> 4U];
            result += digits[value & 15U];
        } else result += static_cast<char>(value);
    }
    return result;
}

const char* error_name(lft::ErrorCode code) {
    switch (code) {
    case lft::ErrorCode::InvalidRequest: return "InvalidRequest";
    case lft::ErrorCode::InvalidState: return "InvalidState";
    case lft::ErrorCode::NotFound: return "NotFound";
    case lft::ErrorCode::AlreadyExists: return "AlreadyExists";
    case lft::ErrorCode::PermissionDenied: return "PermissionDenied";
    case lft::ErrorCode::IoError: return "IoError";
    case lft::ErrorCode::SizeMismatch: return "SizeMismatch";
    case lft::ErrorCode::ResourceLimit: return "ResourceLimit";
    case lft::ErrorCode::InternalError: return "InternalError";
    }
    return "Unknown";
}

lft::Frame receive_response(int fd) {
    auto frame = lft::receive_frame_blocking(fd);
    if (frame.type == lft::MessageType::Error) {
        const auto error = lft::parse_error(frame);
        throw std::runtime_error(std::string("server ") + error_name(error.code) + " (" +
            std::to_string(static_cast<unsigned>(error.code)) + "): " + printable(error.text));
    }
    return frame;
}

void expect(int fd, lft::MessageType type, const char* description) {
    if (receive_response(fd).type != type) throw lft::ProtocolError(description);
}

void require_name(const std::string& name) {
    if (!lft::valid_filename(name)) throw std::invalid_argument("invalid filename: " + printable(name));
}

void check_size(std::uint64_t size) {
    if (size > kMaxTransferSize)
        throw lft::TransferError(lft::ErrorCode::ResourceLimit, "file exceeds the 1 TiB transfer limit");
}

std::string path_basename(const std::string& path) {
    const auto slash = path.find_last_of('/');
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

void upload(const std::string& host, const std::string& port,
            const std::string& path, const std::string& name) {
    require_name(name);
    int raw_fd;
    // O_NONBLOCK 防止恶意 FIFO 在 fstat 检查普通文件前阻塞；普通文件不受影响。
    do { raw_fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK); }
    while (raw_fd < 0 && errno == EINTR);
    lft::UniqueFd file(raw_fd);
    if (!file) throw std::system_error(errno, std::generic_category(), "open local upload source");
    const auto size = lft::regular_file_size(file.get());
    check_size(size);
    auto socket = lft::connect_tcp(host, port);
    lft::send_frame_blocking(socket.get(), lft::make_upload_request(name, size));
    expect(socket.get(), lft::MessageType::UploadReady, "expected UPLOAD_READY");
    std::uint64_t sent = 0;
    while (sent < size) {
        const auto desired = static_cast<std::size_t>(
            std::min<std::uint64_t>(lft::kBlockSize, size - sent));
        auto bytes = lft::read_file_chunk(file.get(), desired);
        if (bytes.size() != desired)
            throw lft::TransferError(lft::ErrorCode::SizeMismatch, "local source ended before advertised size");
        lft::send_frame_blocking(socket.get(), lft::make_data(bytes.data(), bytes.size()));
        sent += bytes.size();
    }
    lft::send_frame_blocking(socket.get(), lft::make_empty(lft::MessageType::Finish));
    expect(socket.get(), lft::MessageType::Finish, "expected final FINISH after upload");
    lft::require_no_buffered_input(socket.get());
    std::cout << "Uploaded " << printable(name) << " (" << size << " bytes)\n";
}

void download(const std::string& host, const std::string& port,
              const std::string& name, const std::string& path) {
    require_name(name);
    const auto local_name = path_basename(path);
    require_name(local_name);
    const auto slash = path.find_last_of('/');
    const auto parent = slash == std::string::npos ? std::string(".") :
        (slash == 0 ? std::string("/") : path.substr(0, slash));
    auto directory = lft::open_root(parent);
    auto socket = lft::connect_tcp(host, port);
    lft::send_frame_blocking(socket.get(), lft::make_download_request(name));
    const auto info = receive_response(socket.get());
    if (info.type != lft::MessageType::FileInfo) throw lft::ProtocolError("expected FILE_INFO");
    const auto size = lft::parse_file_info(info);
    check_size(size);
    lft::TempFile file(directory.get(), local_name);
    std::uint64_t received = 0;
    for (;;) {
        const auto frame = receive_response(socket.get());
        if (frame.type == lft::MessageType::Finish) {
            if (received != size)
                throw lft::TransferError(lft::ErrorCode::SizeMismatch, "early FINISH during download");
            break;
        }
        if (frame.type != lft::MessageType::Data) throw lft::ProtocolError("expected DATA or FINISH");
        // 使用减法做上界检查，防止累计字节数溢出；完整 FINISH 前不得发布目标文件。
        if (frame.body.size() > size - received)
            throw lft::TransferError(lft::ErrorCode::SizeMismatch, "download exceeds advertised size");
        lft::write_file_all(file.fd(), frame.body.data(), frame.body.size());
        received += frame.body.size();
    }
    // 终帧之后已在内核缓冲中的额外字节也属非法状态，必须在本地发布前拒绝。
    lft::require_no_buffered_input(socket.get());
    file.commit();
    std::cout << "Downloaded " << printable(name) << " (" << size << " bytes)\n";
}

void list(const std::string& host, const std::string& port) {
    auto socket = lft::connect_tcp(host, port);
    lft::send_frame_blocking(socket.get(), lft::make_empty(lft::MessageType::ListRequest));
    std::size_t count = 0;
    std::size_t total = 0;
    for (;;) {
        const auto frame = receive_response(socket.get());
        const auto bytes = lft::kHeaderSize + frame.body.size();
        if (bytes > kMaxListBytes - total)
            throw lft::TransferError(lft::ErrorCode::ResourceLimit, "list response exceeds 4 MiB");
        total += bytes;
        if (frame.type == lft::MessageType::Finish) {
            lft::require_no_buffered_input(socket.get());
            break;
        }
        if (frame.type != lft::MessageType::ListEntry) throw lft::ProtocolError("expected LIST_ENTRY or FINISH");
        if (count >= kMaxListEntries)
            throw lft::TransferError(lft::ErrorCode::ResourceLimit, "list response exceeds 10000 entries");
        ++count;
        const auto entry = lft::parse_list_entry(frame);
        std::cout << entry.size << '\t' << printable(entry.name) << '\n';
    }
}

void usage() {
    std::cerr << "Usage:\n  client HOST PORT list\n"
                 "  client HOST PORT upload LOCAL_PATH [REMOTE_NAME]\n"
                 "  client HOST PORT download REMOTE_NAME LOCAL_PATH\n";
}

} // namespace

int main(int argc, char** argv) {
    try {
        if (argc < 4) { usage(); return 2; }
        const std::string command = argv[3];
        if (command == "list" && argc == 4) list(argv[1], argv[2]);
        else if (command == "upload" && (argc == 5 || argc == 6))
            upload(argv[1], argv[2], argv[4], argc == 6 ? argv[5] : path_basename(argv[4]));
        else if (command == "download" && argc == 6)
            download(argv[1], argv[2], argv[4], argv[5]);
        else { usage(); return 2; }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "client: " << printable(error.what()) << '\n';
        return 1;
    }
}
