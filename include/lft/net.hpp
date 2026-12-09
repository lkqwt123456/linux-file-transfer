#pragma once

#include "lft/protocol.hpp"
#include "lft/unique_fd.hpp"

#include <cstdint>
#include <string>

namespace lft {

UniqueFd connect_tcp(const std::string& host, const std::string& port);
UniqueFd listen_tcp(std::uint16_t port, bool nonblocking = false);
void send_frame_blocking(int fd, const Frame& frame);
Frame receive_frame_blocking(int fd);
// 只检查此刻已缓冲的字节，不等待 EOF；终帧后禁止继续处理任何操作。
void require_no_buffered_input(int fd);

} // namespace lft
