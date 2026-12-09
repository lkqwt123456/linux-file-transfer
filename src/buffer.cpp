#include "lft/buffer.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace lft {

ReceiveBuffer::ReceiveBuffer(std::size_t limit) : limit_(limit) {
    if (limit < kMaxFrameSize || limit > kReceiveLimit)
        throw std::invalid_argument("receive limit outside supported range");
    // Reserve once: compaction never grows storage beyond this logical limit.
    storage_.reserve(limit_);
}

void ReceiveBuffer::compact() {
    if (begin_ == 0) return;
    const auto left = size();
    // Destination precedes source; a forward copy is safe for this overlap.
    std::copy(storage_.begin() + static_cast<Bytes::difference_type>(begin_),
              storage_.end(), storage_.begin());
    storage_.resize(left);
    begin_ = 0;
}

void ReceiveBuffer::append(const std::uint8_t* data, std::size_t count) {
    if (count > writable_bytes()) throw ProtocolError("receive buffer limit reached");
    if (count == 0) return;
    if (data == nullptr) throw std::invalid_argument("null receive input");
    if (storage_.size() + count > limit_) compact();
    storage_.insert(storage_.end(), data, data + count);
}

bool ReceiveBuffer::has_complete_frame() const {
    if (size() < kHeaderSize) return false;
    const auto header = decode_header(storage_.data() + begin_, size());
    return size() >= kHeaderSize + header.body_length;
}

std::optional<Frame> ReceiveBuffer::next() {
    if (!has_complete_frame()) return std::nullopt;
    const auto header = decode_header(storage_.data() + begin_, size());
    const auto start = begin_ + kHeaderSize;
    const auto end = start + header.body_length;
    Frame frame{header.type, Bytes(storage_.begin() + static_cast<Bytes::difference_type>(start),
                                  storage_.begin() + static_cast<Bytes::difference_type>(end))};
    validate_frame(frame);
    begin_ = end;
    if (begin_ == storage_.size()) {
        storage_.clear();
        begin_ = 0;
    }
    return frame;
}

void ReceiveBuffer::require_frame_boundary() const {
    if (size() != 0) throw ProtocolError("EOF with unconsumed or incomplete frame");
}

const std::uint8_t* SendBuffer::data() const noexcept {
    return empty() ? nullptr : storage_.data() + offset_;
}

void SendBuffer::load(const Frame& frame) {
    if (!empty()) throw std::logic_error("previous frame still pending");
    auto bytes = encode_frame(frame); // If encoding fails, old state is unchanged.
    storage_ = std::move(bytes);
    offset_ = 0;
}

void SendBuffer::consume(std::size_t count) {
    if (count > remaining()) throw std::out_of_range("send offset exceeds frame");
    offset_ += count;
    if (offset_ == storage_.size()) {
        storage_.clear();
        offset_ = 0;
    }
}

} // namespace lft
