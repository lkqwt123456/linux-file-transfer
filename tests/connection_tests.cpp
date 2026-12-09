#include "lft/connection.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>
#include <fcntl.h>

#include <array>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {
using namespace lft;
void check(bool value, const char* message) { if (!value) throw std::runtime_error(message); }

struct Fixture {
    std::string path;
    UniqueFd root, peer;
    NetworkStats stats;
    std::unique_ptr<Connection> connection;
    ReceiveBuffer incoming;
    Fixture() {
        char pattern[] = "/tmp/lft-connection-tests-XXXXXX";
        check(::mkdtemp(pattern) != nullptr, "mkdtemp");
        path = pattern;
        root = open_root(path);
        int sockets[2];
        check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, sockets) == 0, "socketpair");
        UniqueFd server(sockets[0]);
        peer.reset(sockets[1]);
        const int size = 4096;
        check(::setsockopt(server.get(), SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0, "SO_SNDBUF");
        connection = std::make_unique<Connection>(std::move(server), 2, root.get(), stats);
    }
    ~Fixture() {
        connection.reset();
        root.reset();
        std::error_code error;
        std::filesystem::remove_all(path, error);
    }
    void send_bytes(const Bytes& bytes) {
        std::size_t offset = 0;
        while (offset < bytes.size()) {
            const auto count = ::send(peer.get(), bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
            if (count < 0 && errno == EINTR) continue;
            check(count > 0, "small test input did not fit socket");
            offset += static_cast<std::size_t>(count);
        }
    }
    void send_frame(const Frame& frame) { send_bytes(encode_frame(frame)); }
    TurnResult turn() {
        try { return connection->run_turn(EPOLLIN | EPOLLOUT | EPOLLRDHUP); }
        catch (const TransferError& error) { return connection->fail(error.code(), error.what()); }
        catch (const ProtocolError& error) { return connection->fail(ErrorCode::InvalidRequest, error.what()); }
    }
    std::vector<Frame> drain() {
        std::vector<Frame> frames;
        std::array<std::uint8_t, 16384> buffer{};
        for (;;) {
            const auto count = ::recv(peer.get(), buffer.data(), buffer.size(), 0);
            if (count < 0 && errno == EINTR) continue;
            if (count < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
            check(count > 0, "unexpected peer EOF");
            incoming.append(buffer.data(), static_cast<std::size_t>(count));
            while (auto frame = incoming.next()) frames.push_back(std::move(*frame));
        }
        return frames;
    }
    std::vector<Frame> until_close(bool* continued = nullptr) {
        std::vector<Frame> all;
        for (unsigned i = 0; i < 10000; ++i) {
            const auto result = turn();
            if (continued && result.action == TurnAction::Continue) *continued = true;
            auto frames = drain();
            for (auto& frame : frames) all.push_back(std::move(frame));
            if (result.action == TurnAction::Close) return all;
        }
        throw std::runtime_error("connection state failed to finish within budget");
    }
};

void upload_budget_continuation() {
    Fixture fixture;
    fixture.send_frame(make_upload_request("budget.bin", 80));
    const auto initial = fixture.turn();
    check(initial.action == TurnAction::Wait, "upload should wait for data");
    const auto ready = fixture.drain();
    check(ready.size() == 1 && ready[0].type == MessageType::UploadReady, "missing READY");
    Bytes stream;
    Bytes expected;
    for (unsigned i = 0; i < 80; ++i) {
        const auto value = static_cast<std::uint8_t>(i);
        expected.push_back(value);
        const auto wire = encode_frame(make_data(&value, 1));
        stream.insert(stream.end(), wire.begin(), wire.end());
    }
    const auto finish = encode_frame(make_empty(MessageType::Finish));
    stream.insert(stream.end(), finish.begin(), finish.end());
    fixture.send_bytes(stream);
    bool continued = false;
    const auto result = fixture.until_close(&continued);
    check(continued, "buffered frames did not request a continuation");
    check(result.size() == 1 && result[0].type == MessageType::Finish, "upload final response");
    auto file = open_regular_at(fixture.root.get(), "budget.bin");
    check(read_file_chunk(file.fd.get(), expected.size()) == expected, "upload bytes differ");
}

void state_errors_and_eof() {
    {
        Fixture fixture;
        const std::uint8_t value = 1;
        fixture.send_frame(make_data(&value, 1));
        const auto frames = fixture.until_close();
        check(frames.size() == 1 && parse_error(frames[0]).code == ErrorCode::InvalidState, "DATA before request accepted");
    }
    for (bool oversize : {false, true}) {
        Fixture fixture;
        fixture.send_frame(make_upload_request("bad.bin", 1));
        fixture.turn();
        (void)fixture.drain();
        if (oversize) {
            const Bytes block{1, 2};
            fixture.send_frame(make_data(block.data(), block.size()));
        } else fixture.send_frame(make_empty(MessageType::Finish));
        const auto result = fixture.until_close();
        check(result.size() == 1 && parse_error(result[0]).code == ErrorCode::SizeMismatch, "size mismatch accepted");
        check(!std::filesystem::exists(fixture.path + "/bad.bin"), "bad upload published");
        for (const auto& item : std::filesystem::directory_iterator(fixture.path)) {
            (void)item;
            throw std::runtime_error("failed upload left temporary file");
        }
    }
    {
        Fixture fixture;
        auto wire = encode_frame(make_download_request("missing"));
        wire.resize(kHeaderSize + 1);
        fixture.send_bytes(wire);
        check(::shutdown(fixture.peer.get(), SHUT_WR) == 0, "shutdown truncated input");
        const auto frames = fixture.until_close();
        check(frames.size() == 1 && frames[0].type == MessageType::Error, "partial body EOF accepted");
    }
}

void download_backpressure_and_half_close() {
    Fixture fixture;
    Bytes expected(512 * 1024);
    for (std::size_t i = 0; i < expected.size(); ++i) expected[i] = static_cast<std::uint8_t>(i * 31);
    {
        TempFile file(fixture.root.get(), "large.bin");
        write_file_all(file.fd(), expected.data(), expected.size());
        file.commit();
    }
    fixture.send_frame(make_download_request("large.bin"));
    check(::shutdown(fixture.peer.get(), SHUT_WR) == 0, "half-close request");
    auto result = fixture.turn(); // 暂不读取，迫使真实非阻塞 send 遇到背压。
    check(result.action == TurnAction::Wait && (result.interests & EPOLLOUT) != 0, "pending output not armed");
    check(fixture.stats.send_eagain > 0 && fixture.stats.short_sends > 0, "real partial send/EAGAIN not reached");
    auto frames = fixture.drain();
    const auto more = fixture.until_close();
    frames.insert(frames.end(), more.begin(), more.end());
    check(!frames.empty() && parse_file_info(frames.front()) == expected.size(), "FILE_INFO");
    check(frames.back().type == MessageType::Finish, "download FINISH");
    Bytes actual;
    for (std::size_t i = 1; i + 1 < frames.size(); ++i) {
        check(frames[i].type == MessageType::Data, "download frame order");
        actual.insert(actual.end(), frames[i].body.begin(), frames[i].body.end());
    }
    check(actual == expected, "backpressured download corrupted");
}
} // namespace

int main() {
    try {
        upload_budget_continuation();
        std::cout << "[PASS] buffered frames continue without a new kernel event\n";
        state_errors_and_eof();
        std::cout << "[PASS] state order, size mismatch, temporary cleanup, truncated EOF\n";
        download_backpressure_and_half_close();
        std::cout << "[PASS] real socketpair short send/EAGAIN and half-close response\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
