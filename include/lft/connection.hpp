#pragma once

#include "lft/buffer.hpp"
#include "lft/storage.hpp"

#include <atomic>
#include <cstdint>
#include <memory>

namespace lft {

struct NetworkStats {
    std::atomic<std::uint64_t> send_eagain{0}, recv_eagain{0}, short_sends{0};
    std::atomic<std::uint64_t> tasks{0}, accepted{0}, queue_rejected{0};
};

enum class TurnAction { Wait, Continue, Close };
struct TurnResult { TurnAction action; std::uint32_t interests = 0; };
enum class Ownership { Armed, Scheduled, Running, Closing };
enum class Operation { None, Upload, Download, List };
enum class Phase { Request, SendingReady, Upload, Download, Listing, Final, Error };

class Connection {
public:
    Connection(UniqueFd socket, std::uint64_t id, int root_fd, NetworkStats& stats);
    const std::uint64_t id;
    int fd() const noexcept { return socket_.get(); }
    // 仅连接表 mutex 内访问，不是协议状态；用于任务认领与交接。
    Ownership ownership = Ownership::Armed;
    TurnResult run_turn(std::uint32_t events);
    TurnResult fail(ErrorCode code, const char* text) noexcept;
private:
    void handle(const Frame& frame);
    void produce_download();
    TurnResult yield_result() const;
    std::uint32_t interests() const noexcept;
    bool accepts_frames() const noexcept;

    UniqueFd socket_;
    int root_fd_; // Server 根目录的借用，Server 在 join 后才释放。
    NetworkStats& stats_;
    Operation operation_ = Operation::None;
    Phase phase_ = Phase::Request;
    ReceiveBuffer receive_;
    SendBuffer send_;
    UniqueFd file_;
    std::unique_ptr<TempFile> temporary_;
    std::unique_ptr<DirectoryCursor> directory_;
    std::uint64_t total_ = 0;
    std::uint64_t transferred_ = 0;
    std::size_t list_bytes_ = 0;
    bool peer_eof_ = false;
};

} // namespace lft
