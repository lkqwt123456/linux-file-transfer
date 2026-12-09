#include "lft/net.hpp"
#include "lft/storage.hpp"

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <system_error>

namespace {

constexpr std::uint64_t kMaxTransferSize = std::uint64_t{1} << 40;
volatile std::sig_atomic_t stop_requested = 0;

extern "C" void request_stop(int) {
    // 信号处理器只修改标志；不输出、不关闭 fd、不调用非异步信号安全函数。
    stop_requested = 1;
}

void install_signal_handlers() {
    struct sigaction action{};
    action.sa_handler = request_stop;
    ::sigemptyset(&action.sa_mask);
    action.sa_flags = 0; // 不使用 SA_RESTART，让空闲 accept 能被 SIGINT/TERM 中断。
    if (::sigaction(SIGINT, &action, nullptr) < 0 || ::sigaction(SIGTERM, &action, nullptr) < 0)
        throw std::system_error(errno, std::generic_category(), "sigaction");
}

struct Options {
    std::uint16_t port = 9000;
    std::string root;
    bool upload_only = false;
};

std::uint16_t parse_port(const std::string& text) {
    unsigned value = 0;
    if (text.empty()) throw std::invalid_argument("empty port");
    for (char character : text) {
        if (character < '0' || character > '9') throw std::invalid_argument("port must be numeric");
        value = value * 10 + static_cast<unsigned>(character - '0');
        if (value > 65535) throw std::invalid_argument("port must be in 1..65535");
    }
    if (value == 0) throw std::invalid_argument("port must be in 1..65535");
    return static_cast<std::uint16_t>(value);
}

Options parse_options(int argc, char** argv) {
    Options options;
    bool have_port = false;
    bool have_root = false;
    bool have_operation = false;
    for (int index = 1; index < argc; ++index) {
        const std::string option = argv[index];
        if (index + 1 >= argc) throw std::invalid_argument("missing argument for " + option);
        const std::string value = argv[++index];
        if (option == "--port" && !have_port) {
            options.port = parse_port(value); have_port = true;
        } else if (option == "--root" && !have_root) {
            options.root = value; have_root = true;
        } else if (option == "--operation" && !have_operation && value == "upload") {
            options.upload_only = true; have_operation = true;
        } else throw std::invalid_argument("unknown, duplicate or invalid option: " + option);
    }
    if (!have_root || options.root.empty()) throw std::invalid_argument("--root PATH is required");
    return options;
}

void check_size(std::uint64_t size) {
    if (size > kMaxTransferSize)
        throw lft::TransferError(lft::ErrorCode::ResourceLimit, "file exceeds the 1 TiB transfer limit");
}

// 一旦发送抛错，可能已有半帧进入 TCP 流；此后绝不能把 ERROR 塞入该帧。
void send_checked(int fd, const lft::Frame& frame, bool& can_send_error) {
    can_send_error = false;
    lft::send_frame_blocking(fd, frame);
    can_send_error = true;
}

void reject_buffered_input(int fd) {
    std::uint8_t byte = 0;
    for (;;) {
        const auto count = ::recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        if (count > 0)
            throw lft::TransferError(lft::ErrorCode::InvalidState, "unexpected bytes after operation end");
        if (count == 0 || (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) return;
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "peek trailing bytes");
    }
}

void upload(int fd, int rootfd, const lft::Frame& request, bool& can_send_error) {
    const auto info = lft::parse_upload_request(request);
    check_size(info.size);
    lft::TempFile file(rootfd, info.name);
    send_checked(fd, lft::make_empty(lft::MessageType::UploadReady), can_send_error);
    std::uint64_t received = 0;
    for (;;) {
        const auto frame = lft::receive_frame_blocking(fd);
        if (frame.type == lft::MessageType::Finish) {
            if (received != info.size)
                throw lft::TransferError(lft::ErrorCode::SizeMismatch, "FINISH before advertised upload size");
            // 检查内核里已经收到的额外帧或残留字节；不能把它们解释为第二个操作。
            reject_buffered_input(fd);
            break;
        }
        if (frame.type != lft::MessageType::Data)
            throw lft::TransferError(lft::ErrorCode::InvalidState, "upload expects DATA or FINISH");
        if (frame.body.size() > info.size - received)
            throw lft::TransferError(lft::ErrorCode::SizeMismatch, "upload exceeds advertised size");
        lft::write_file_all(file.fd(), frame.body.data(), frame.body.size());
        received += frame.body.size();
    }
    // commit 完成关闭检查和无覆盖发布后，才允许发送成功 FINISH。
    file.commit();
    send_checked(fd, lft::make_empty(lft::MessageType::Finish), can_send_error);
}

void download(int fd, int rootfd, const lft::Frame& request, bool& can_send_error) {
    auto file = lft::open_regular_at(rootfd, lft::parse_download_request(request));
    check_size(file.size);
    reject_buffered_input(fd);
    send_checked(fd, lft::make_file_info(file.size), can_send_error);
    std::uint64_t sent = 0;
    while (sent < file.size) {
        const auto desired = static_cast<std::size_t>(
            std::min<std::uint64_t>(lft::kBlockSize, file.size - sent));
        const auto bytes = lft::read_file_chunk(file.fd.get(), desired);
        if (bytes.size() != desired)
            throw lft::TransferError(lft::ErrorCode::SizeMismatch, "source ended before advertised size");
        send_checked(fd, lft::make_data(bytes.data(), bytes.size()), can_send_error);
        sent += bytes.size();
    }
    reject_buffered_input(fd);
    send_checked(fd, lft::make_empty(lft::MessageType::Finish), can_send_error);
}

void list(int fd, int rootfd, bool& can_send_error) {
    reject_buffered_input(fd);
    lft::DirectoryCursor cursor(rootfd);
    for (;;) {
        const auto result = cursor.next();
        if (result.state == lft::ScanState::End) break;
        if (result.state == lft::ScanState::Yield) continue;
        send_checked(fd, lft::make_list_entry(result.file.name, result.file.size), can_send_error);
    }
    reject_buffered_input(fd);
    send_checked(fd, lft::make_empty(lft::MessageType::Finish), can_send_error);
}

// 系统错误消息可能不是 UTF-8，转成有界 ASCII 才能保证 ERROR 本身可编码。
std::string safe_error_text(const char* message) {
    std::string text;
    for (const auto* at = reinterpret_cast<const unsigned char*>(message);
         *at != 0 && text.size() < lft::kMaxErrorTextSize; ++at) {
        text += (*at >= 0x20 && *at < 0x7f) ? static_cast<char>(*at) : '?';
    }
    return text;
}

void reply_error(int fd, bool can_send_error, lft::ErrorCode code, const std::exception& error) {
    const auto text = safe_error_text(error.what());
    std::cerr << "blocking_server: connection: " << text << '\n';
    if (!can_send_error) return;
    try { lft::send_frame_blocking(fd, lft::make_error(code, text)); }
    catch (const std::exception&) { /* ERROR 自身发送失败时仅关闭连接。 */ }
}

void serve_connection(int fd, int rootfd, bool upload_only) {
    bool can_send_error = true;
    try {
        const auto request = lft::receive_frame_blocking(fd);
        if (upload_only && request.type != lft::MessageType::UploadRequest)
            throw lft::TransferError(lft::ErrorCode::InvalidRequest, "this stage only allows upload");
        switch (request.type) {
        case lft::MessageType::UploadRequest: upload(fd, rootfd, request, can_send_error); break;
        case lft::MessageType::DownloadRequest: download(fd, rootfd, request, can_send_error); break;
        case lft::MessageType::ListRequest: list(fd, rootfd, can_send_error); break;
        default: throw lft::TransferError(lft::ErrorCode::InvalidState, "expected one operation request");
        }
    } catch (const lft::TransferError& error) {
        reply_error(fd, can_send_error, error.code(), error);
    } catch (const lft::ProtocolError& error) {
        reply_error(fd, can_send_error, lft::ErrorCode::InvalidRequest, error);
    } catch (const std::system_error& error) {
        reply_error(fd, can_send_error, lft::ErrorCode::IoError, error);
    } catch (const std::exception& error) {
        reply_error(fd, can_send_error, lft::ErrorCode::InternalError, error);
    }
}

} // namespace

int main(int argc, char** argv) {
    try {
        if (argc == 2 && std::string(argv[1]) == "--help") {
            std::cout << "Usage: blocking_server [--port N] --root PATH [--operation upload]\n";
            return 0;
        }
        const auto options = parse_options(argc, argv);
        auto root = lft::open_root(options.root);
        install_signal_handlers();
        auto listener = lft::listen_tcp(options.port);
        std::cout << "Teaching blocking server listening on 0.0.0.0:" << options.port << '\n';
        // 教学中间实现：单线程、一次处理一个连接；活动连接可能无限阻塞，
        // 不承诺收到退出信号后立刻中断正在执行的网络/磁盘操作。
        while (!stop_requested) {
            lft::UniqueFd connection(::accept4(listener.get(), nullptr, nullptr, SOCK_CLOEXEC));
            if (!connection) {
                if (errno == EINTR) continue;
                if (errno == ECONNABORTED || errno == EPROTO) continue;
                throw std::system_error(errno, std::generic_category(), "accept");
            }
            if (stop_requested) break;
            serve_connection(connection.get(), root.get(), options.upload_only);
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "blocking_server: " << safe_error_text(error.what()) << '\n';
        return 1;
    }
}
