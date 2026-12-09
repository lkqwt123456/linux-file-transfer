#include "lft/net.hpp"

#include <array>
#include <cerrno>
#include <memory>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <system_error>
#include <utility>

namespace lft {
namespace {

[[noreturn]] void socket_error(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}

void receive_exact(int fd, std::uint8_t* data, std::size_t size) {
    std::size_t done = 0;
    while (done < size) {
        const auto count = ::recv(fd, data + done, size - done, 0);
        if (count > 0) done += static_cast<std::size_t>(count);
        else if (count == 0) throw ProtocolError("truncated stream: EOF before required frame bytes");
        else if (errno != EINTR) socket_error("recv");
    }
}

// 阻塞 connect 被信号打断后连接仍可能正在建立；等待结果，不重复发起连接。
int finish_connect(int fd) {
    pollfd event{fd, POLLOUT, 0};
    int result;
    do { result = ::poll(&event, 1, -1); } while (result < 0 && errno == EINTR);
    if (result < 0) return errno;
    int error = 0;
    socklen_t length = sizeof(error);
    do { result = ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length); }
    while (result < 0 && errno == EINTR);
    return result < 0 ? errno : error;
}

} // namespace

UniqueFd connect_tcp(const std::string& host, const std::string& port) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    addrinfo* raw = nullptr;
    int status;
    do { status = ::getaddrinfo(host.c_str(), port.c_str(), &hints, &raw); }
    while (status == EAI_SYSTEM && errno == EINTR);
    if (status != 0) {
        if (status == EAI_SYSTEM) socket_error("getaddrinfo");
        throw std::runtime_error(std::string("getaddrinfo: ") + ::gai_strerror(status));
    }
    std::unique_ptr<addrinfo, decltype(&::freeaddrinfo)> addresses(raw, ::freeaddrinfo);
    int last_error = EHOSTUNREACH;
    for (auto* address = addresses.get(); address; address = address->ai_next) {
        int raw_fd;
        do { raw_fd = ::socket(address->ai_family, address->ai_socktype | SOCK_CLOEXEC,
                                address->ai_protocol); }
        while (raw_fd < 0 && errno == EINTR);
        UniqueFd fd(raw_fd);
        if (!fd) { last_error = errno; continue; }
        if (::connect(fd.get(), address->ai_addr, address->ai_addrlen) == 0) return fd;
        last_error = errno;
        if (last_error == EINTR) last_error = finish_connect(fd.get());
        if (last_error == 0 || last_error == EISCONN) return fd;
    }
    throw std::system_error(last_error, std::generic_category(), "connect " + host + ":" + port);
}

UniqueFd listen_tcp(std::uint16_t port, bool nonblocking) {
    const int flags = SOCK_STREAM | SOCK_CLOEXEC | (nonblocking ? SOCK_NONBLOCK : 0);
    int raw_fd;
    do { raw_fd = ::socket(AF_INET, flags, IPPROTO_TCP); } while (raw_fd < 0 && errno == EINTR);
    UniqueFd fd(raw_fd);
    if (!fd) socket_error("socket");
    const int enabled = 1;
    int result;
    do { result = ::setsockopt(fd.get(), SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)); }
    while (result < 0 && errno == EINTR);
    if (result < 0) socket_error("setsockopt SO_REUSEADDR");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port);
    do { result = ::bind(fd.get(), reinterpret_cast<const sockaddr*>(&address), sizeof(address)); }
    while (result < 0 && errno == EINTR);
    if (result < 0) socket_error("bind");
    do { result = ::listen(fd.get(), 128); } while (result < 0 && errno == EINTR);
    if (result < 0) socket_error("listen");
    return fd;
}

void send_frame_blocking(int fd, const Frame& frame) {
    // 统一由协议编码器按大端字段序列化，绝不发送原始 struct。
    const auto bytes = encode_frame(frame);
    std::size_t done = 0;
    while (done < bytes.size()) {
        const auto count = ::send(fd, bytes.data() + done, bytes.size() - done, MSG_NOSIGNAL);
        if (count > 0) done += static_cast<std::size_t>(count);
        else if (count == 0) throw std::runtime_error("send made no progress");
        else if (errno != EINTR) socket_error("send");
    }
}

Frame receive_frame_blocking(int fd) {
    std::array<std::uint8_t, kHeaderSize> bytes{};
    receive_exact(fd, bytes.data(), bytes.size());
    // 必须先检查头部类型及长度，再按经过上限校验的长度分配消息体。
    const auto header = decode_header(bytes.data(), bytes.size());
    Frame frame{header.type, Bytes(header.body_length)};
    receive_exact(fd, frame.body.data(), frame.body.size());
    validate_frame(frame);
    return frame;
}

void require_no_buffered_input(int fd) {
    std::uint8_t byte = 0;
    for (;;) {
        const auto count = ::recv(fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        if (count > 0) throw ProtocolError("unexpected bytes after final FINISH");
        if (count == 0 || (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) return;
        if (errno != EINTR) socket_error("peek trailing bytes");
    }
}

} // namespace lft
