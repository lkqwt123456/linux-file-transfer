#pragma once

#include "lft/protocol.hpp"

#include <optional>

namespace lft {

// Single task owns this object. It is deliberately not internally synchronized.
class ReceiveBuffer {
public:
    explicit ReceiveBuffer(std::size_t limit = kReceiveLimit);
    // Connection objects stay in place behind shared_ptr. Prohibit accidental
    // state copies and default moves that would leave a stale parsing offset.
    ReceiveBuffer(const ReceiveBuffer&) = delete;
    ReceiveBuffer& operator=(const ReceiveBuffer&) = delete;
    ReceiveBuffer(ReceiveBuffer&&) = delete;
    ReceiveBuffer& operator=(ReceiveBuffer&&) = delete;
    std::size_t size() const noexcept { return storage_.size() - begin_; }
    std::size_t writable_bytes() const noexcept { return limit_ - size(); }
    void append(const std::uint8_t* data, std::size_t size);
    std::optional<Frame> next();
    // A complete buffered frame can progress without another kernel read event.
    // Invalid headers throw here, just as they do in next().
    bool has_complete_frame() const;
    // Call after recv()==0. Clean frame boundary is not transfer success;
    // the operation state machine must independently require FINISH.
    void require_frame_boundary() const;
private:
    void compact();
    Bytes storage_;
    std::size_t begin_ = 0;
    std::size_t limit_;
};

// Exactly one outstanding frame. No unbounded outgoing-message queue.
class SendBuffer {
public:
    SendBuffer() = default;
    SendBuffer(const SendBuffer&) = delete;
    SendBuffer& operator=(const SendBuffer&) = delete;
    SendBuffer(SendBuffer&&) = delete;
    SendBuffer& operator=(SendBuffer&&) = delete;
    bool empty() const noexcept { return offset_ == storage_.size(); }
    std::size_t remaining() const noexcept { return storage_.size() - offset_; }
    std::size_t offset() const noexcept { return offset_; }
    const std::uint8_t* data() const noexcept;
    void load(const Frame& frame);
    // Advance only on send()>0. EINTR/EAGAIN must leave the offset unchanged.
    void consume(std::size_t count);
private:
    Bytes storage_;
    std::size_t offset_ = 0;
};

} // namespace lft
