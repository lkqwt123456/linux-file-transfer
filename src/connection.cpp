#include "lft/connection.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>

namespace lft {
namespace {
constexpr std::uint64_t kMaxFileSize = UINT64_C(1) << 40;
constexpr std::size_t kTurnBytes = 256 * 1024;
constexpr std::size_t kTurnFrames = 32;
constexpr std::size_t kTurnSteps = 128;
constexpr std::size_t kMaxListBytes = 4 * 1024 * 1024;

void check_size(std::uint64_t size) {
    if (size > kMaxFileSize || size > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()))
        throw TransferError(ErrorCode::ResourceLimit, "file exceeds size limit");
}

[[noreturn]] void socket_error(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}
} // namespace

Connection::Connection(UniqueFd socket, std::uint64_t value, int root_fd, NetworkStats& stats)
    : id(value), socket_(std::move(socket)), root_fd_(root_fd), stats_(stats) {}

bool Connection::accepts_frames() const noexcept {
    return phase_ == Phase::Request || phase_ == Phase::Upload;
}

std::uint32_t Connection::interests() const noexcept {
    std::uint32_t mask = EPOLLONESHOT;
    if (!peer_eof_ && receive_.writable_bytes() != 0 && phase_ != Phase::Error)
        mask |= EPOLLIN | EPOLLRDHUP;
    if (!send_.empty()) mask |= EPOLLOUT;
    return mask;
}

TurnResult Connection::yield_result() const {
    // 用户态仍可推进的工作不能依赖下一次 EPOLLIN，否则预算切断后会挂起。
    if (send_.empty() &&
        ((accepts_frames() && receive_.has_complete_frame()) ||
         phase_ == Phase::SendingReady || phase_ == Phase::Download ||
         phase_ == Phase::Listing || phase_ == Phase::Final || phase_ == Phase::Error ||
         (accepts_frames() && peer_eof_)))
        return {TurnAction::Continue, 0};
    const auto mask = interests();
    if (mask == EPOLLONESHOT) return {TurnAction::Close, 0};
    return {TurnAction::Wait, mask};
}

void Connection::handle(const Frame& frame) {
    if (phase_ == Phase::Request) {
        switch (frame.type) {
        case MessageType::UploadRequest: {
            const auto request = parse_upload_request(frame);
            check_size(request.size);
            temporary_ = std::make_unique<TempFile>(root_fd_, request.name);
            total_ = request.size;
            operation_ = Operation::Upload;
            phase_ = Phase::SendingReady;
            send_.load(make_empty(MessageType::UploadReady));
            return;
        }
        case MessageType::DownloadRequest: {
            auto opened = open_regular_at(root_fd_, parse_download_request(frame));
            check_size(opened.size);
            total_ = opened.size;
            file_ = std::move(opened.fd);
            operation_ = Operation::Download;
            phase_ = Phase::Download;
            send_.load(make_file_info(total_));
            return;
        }
        case MessageType::ListRequest:
            directory_ = std::make_unique<DirectoryCursor>(root_fd_);
            operation_ = Operation::List;
            phase_ = Phase::Listing;
            return;
        default: throw TransferError(ErrorCode::InvalidState, "expected one operation request");
        }
    }
    if (phase_ != Phase::Upload)
        throw TransferError(ErrorCode::InvalidState, "unexpected application message");
    if (frame.type == MessageType::Data) {
        if (frame.body.size() > total_ - transferred_)
            throw TransferError(ErrorCode::SizeMismatch, "upload exceeds declared size");
        write_file_all(temporary_->fd(), frame.body.data(), frame.body.size());
        transferred_ += frame.body.size();
    } else if (frame.type == MessageType::Finish) {
        if (transferred_ != total_)
            throw TransferError(ErrorCode::SizeMismatch, "upload is incomplete");
        if (receive_.size() != 0)
            throw TransferError(ErrorCode::InvalidState, "bytes after upload FINISH");
        temporary_->commit();
        temporary_.reset();
        phase_ = Phase::Final;
        send_.load(make_empty(MessageType::Finish));
    } else throw TransferError(ErrorCode::InvalidState, "expected DATA or FINISH");
}

void Connection::produce_download() {
    if (transferred_ == total_) {
        file_.reset();
        phase_ = Phase::Final;
        send_.load(make_empty(MessageType::Finish));
        return;
    }
    const auto desired = static_cast<std::size_t>(std::min<std::uint64_t>(kBlockSize, total_ - transferred_));
    auto block = read_file_chunk(file_.get(), desired);
    if (block.size() != desired)
        throw TransferError(ErrorCode::IoError, "file truncated during download");
    transferred_ += block.size();
    // 仅在上一帧排空后调用；不会提前读下一块。
    send_.load({MessageType::Data, std::move(block)});
}

TurnResult Connection::run_turn(std::uint32_t events) {
    if ((events & EPOLLERR) != 0) {
        int error = 0;
        socklen_t length = sizeof(error);
        if (::getsockopt(fd(), SOL_SOCKET, SO_ERROR, &error, &length) < 0) socket_error("SO_ERROR");
        if (error != 0) throw std::system_error(error, std::generic_category(), "socket error event");
    }
    std::size_t bytes = kTurnBytes;
    std::size_t frames = kTurnFrames;
    bool read_blocked = false;
    bool write_blocked = false;
    bool scanned_directory = false;
    std::array<std::uint8_t, 16 * 1024> input{};

    for (std::size_t steps = 0; steps < kTurnSteps; ++steps) {
        if (bytes == 0 || frames == 0) return yield_result();
        // 一轮仅在首次 EAGAIN 前尝试读取；上传数据立即按帧落盘。
        // 下载期间也读入少量控制字节，以拒绝客户端非法多任务请求。
        if (!peer_eof_ && !read_blocked && receive_.writable_bytes() != 0 && phase_ != Phase::Error) {
            const auto capacity = std::min({input.size(), receive_.writable_bytes(), bytes});
            const auto count = ::recv(fd(), input.data(), capacity, 0);
            if (count > 0) {
                const auto n = static_cast<std::size_t>(count);
                receive_.append(input.data(), n);
                bytes -= n;
            } else if (count == 0) peer_eof_ = true;
            else if (errno == EINTR) continue;
            else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                ++stats_.recv_eagain;
                read_blocked = true;
                if ((events & EPOLLHUP) != 0) return {TurnAction::Close, 0};
            } else socket_error("recv");
        }

        if ((phase_ == Phase::Download || phase_ == Phase::Listing || phase_ == Phase::Final) &&
            receive_.size() != 0)
            throw TransferError(ErrorCode::InvalidState, "one operation per connection");

        if (!send_.empty()) {
            if (bytes == 0) return yield_result();
            const auto requested = std::min(send_.remaining(), bytes);
            const auto count = ::send(fd(), send_.data(), requested, MSG_NOSIGNAL);
            if (count > 0) {
                const auto n = static_cast<std::size_t>(count);
                if (n < requested) ++stats_.short_sends;
                send_.consume(n);
                bytes -= n;
            } else if (count == 0) throw std::runtime_error("send made no progress");
            else if (errno == EINTR) continue;
            else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                ++stats_.send_eagain;
                write_blocked = true;
            } else socket_error("send");
            if (!send_.empty()) {
                if (write_blocked) return {TurnAction::Wait, interests()};
                continue;
            }
        }

        if (phase_ == Phase::Error || phase_ == Phase::Final) return {TurnAction::Close, 0};
        if (phase_ == Phase::SendingReady) {
            phase_ = Phase::Upload;
            continue;
        }
        if (accepts_frames()) {
            if (auto frame = receive_.next()) {
                --frames;
                handle(*frame);
                continue;
            }
            if (peer_eof_) {
                receive_.require_frame_boundary();
                throw TransferError(ErrorCode::SizeMismatch, "EOF before operation completed");
            }
            if (read_blocked) return {TurnAction::Wait, interests()};
        } else if (phase_ == Phase::Download) {
            produce_download();
        } else if (phase_ == Phase::Listing) {
            if (scanned_directory) return {TurnAction::Continue, 0};
            scanned_directory = true;
            const auto result = directory_->next(128);
            if (result.state == ScanState::Yield) return {TurnAction::Continue, 0};
            if (result.state == ScanState::End) {
                directory_.reset();
                phase_ = Phase::Final;
                send_.load(make_empty(MessageType::Finish));
            } else {
                const auto frame = make_list_entry(result.file.name, result.file.size);
                const auto cost = kHeaderSize + frame.body.size();
                if (cost > kMaxListBytes - list_bytes_)
                    throw TransferError(ErrorCode::ResourceLimit, "directory listing too large");
                list_bytes_ += cost;
                send_.load(frame);
            }
        }
    }
    return yield_result();
}

TurnResult Connection::fail(ErrorCode code, const char* text) noexcept {
    temporary_.reset();
    file_.reset();
    directory_.reset();
    // 不能把 ERROR 插入未完成的 DATA/INFO 帧，即使只是发送了一部分头。
    if (!send_.empty()) return {TurnAction::Close, 0};
    try {
        send_.load(make_error(code, text));
        phase_ = Phase::Error;
        return {TurnAction::Continue, 0};
    } catch (...) { return {TurnAction::Close, 0}; }
}

} // namespace lft
