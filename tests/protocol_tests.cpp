#include "lft/buffer.hpp"

#include <algorithm>
#include <functional>
#include <iostream>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace {
using namespace lft;

void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

template<class Exception = ProtocolError, class Function>
void rejects(Function&& function) {
    bool caught = false;
    try { function(); } catch (const Exception&) { caught = true; }
    check(caught, "expected exception was not thrown");
}

Frame roundtrip(const Frame& frame) {
    ReceiveBuffer buffer;
    const auto wire = encode_frame(frame);
    buffer.append(wire.data(), wire.size());
    auto decoded = buffer.next();
    check(decoded.has_value(), "missing frame");
    check(decoded->type == frame.type && decoded->body == frame.body, "frame mismatch");
    check(!buffer.next().has_value(), "unexpected extra frame");
    buffer.require_frame_boundary();
    return std::move(*decoded);
}

void golden_bytes() {
    const Bytes expected{
        0x4c, 0x46, 0x54, 0x31, 0, 1, 0, 1, 0, 0, 0, 11,
        1, 2, 3, 4, 5, 6, 7, 8, 0, 1, 0x61
    };
    const auto request = make_upload_request("a", UINT64_C(0x0102030405060708));
    check(encode_frame(request) == expected, "network byte order differs from golden bytes");
    ReceiveBuffer buffer;
    buffer.append(expected.data(), expected.size());
    const auto decoded = parse_upload_request(*buffer.next());
    check(decoded.name == "a" && decoded.size == UINT64_C(0x0102030405060708), "golden decode");
    const auto info = encode_frame(make_file_info(std::numeric_limits<std::uint64_t>::max()));
    check(info.size() == 20 && std::all_of(info.begin() + 12, info.end(),
          [](std::uint8_t value) { return value == 0xff; }), "u64 boundary");
    Bytes block(kBlockSize, 0xab);
    const auto data = encode_frame(make_data(block.data(), block.size()));
    check(data[8] == 0 && data[9] == 1 && data[10] == 0 && data[11] == 0,
          "65536-byte length requires u32");
}

void all_message_types() {
    const std::string name = u8"中文 file.bin";
    const auto upload = parse_upload_request(roundtrip(make_upload_request(name, 0)));
    check(upload.name == name && upload.size == 0, "empty-file upload metadata");
    check(parse_download_request(roundtrip(make_download_request(name))) == name, "download name");
    check(parse_file_info(roundtrip(make_file_info(UINT64_C(1) << 40))) == (UINT64_C(1) << 40),
          "64-bit file size");
    const auto entry = parse_list_entry(roundtrip(make_list_entry(name, 99)));
    check(entry.name == name && entry.size == 99, "list metadata");
    roundtrip(make_empty(MessageType::UploadReady));
    roundtrip(make_empty(MessageType::ListRequest));
    roundtrip(make_empty(MessageType::Finish));
    const auto error = parse_error(roundtrip(make_error(ErrorCode::IoError, u8"磁盘写入失败")));
    check(error.code == ErrorCode::IoError && error.text == u8"磁盘写入失败", "error metadata");
    roundtrip(make_error(ErrorCode::InternalError, ""));
    roundtrip(make_error(ErrorCode::InternalError, std::string(kMaxErrorTextSize, 'x')));
    for (const auto length : {std::size_t(1), kBlockSize - 1, kBlockSize}) {
        Bytes block(length);
        for (std::size_t i = 0; i < length; ++i) block[i] = static_cast<std::uint8_t>(i);
        roundtrip(make_data(block.data(), block.size()));
    }
}

void fragmented_and_coalesced() {
    const auto wire = encode_frame(make_upload_request(u8"带 空格.dat", 123456));
    for (std::size_t split = 0; split <= wire.size(); ++split) {
        ReceiveBuffer buffer;
        buffer.append(wire.data(), split);
        if (split < wire.size()) check(!buffer.next(), "decoded incomplete frame");
        buffer.append(wire.data() + split, wire.size() - split);
        check(buffer.next().has_value(), "split frame missing");
        buffer.require_frame_boundary();
    }
    ReceiveBuffer bytewise;
    for (std::size_t i = 0; i < wire.size(); ++i) {
        bytewise.append(&wire[i], 1);
        check(bytewise.has_complete_frame() == (i + 1 == wire.size()), "bytewise readiness");
    }
    check(bytewise.next().has_value(), "bytewise parse");

    const auto finish = encode_frame(make_empty(MessageType::Finish));
    Bytes combined = wire;
    combined.insert(combined.end(), finish.begin(), finish.end());
    combined.insert(combined.end(), wire.begin(), wire.begin() + 5);
    ReceiveBuffer buffer;
    buffer.append(combined.data(), combined.size());
    check(buffer.next()->type == MessageType::UploadRequest, "coalesced request");
    // A future fairness-budget yield can detect work without another recv().
    check(buffer.has_complete_frame(), "buffered work readiness");
    check(buffer.next()->type == MessageType::Finish, "coalesced finish");
    check(!buffer.next(), "partial trailing header parsed");
    rejects([&] { buffer.require_frame_boundary(); });
    buffer.append(wire.data() + 5, wire.size() - 5);
    check(buffer.next().has_value(), "trailing frame completion");
    buffer.require_frame_boundary();

    ReceiveBuffer partial_body;
    partial_body.append(wire.data(), wire.size() - 1);
    rejects([&] { partial_body.require_frame_boundary(); });
}

void malformed_frames() {
    auto header = encode_frame(make_file_info(1));
    auto reject_header = [](const Bytes& bytes) {
        ReceiveBuffer buffer;
        buffer.append(bytes.data(), kHeaderSize);
        rejects([&] { (void)buffer.next(); });
    };
    auto bad = header; bad[0] = 0; reject_header(bad);
    bad = header; bad[5] = 2; reject_header(bad);
    bad = header; bad[7] = 99; reject_header(bad);
    bad = header; bad[11] = 9; reject_header(bad);
    bad = header; bad[7] = static_cast<std::uint8_t>(MessageType::Data);
    bad[8] = 0; bad[9] = 1; bad[10] = 0; bad[11] = 1; reject_header(bad); // 65537
    bad[9] = 0; bad[11] = 0; reject_header(bad); // empty DATA
    bad = header; bad[7] = static_cast<std::uint8_t>(MessageType::Finish); reject_header(bad);
    rejects([&] { (void)decode_header(header.data(), kHeaderSize - 1); });

    auto request = make_download_request("abc");
    request.body[1] = 2; rejects([&] { (void)encode_frame(request); }); // trailing byte
    request.body[1] = 4; rejects([&] { (void)encode_frame(request); }); // missing byte
    rejects([] { (void)encode_frame({static_cast<MessageType>(42), {}}); });
    rejects([] { (void)make_empty(MessageType::Data); });
    rejects([] { (void)make_empty(MessageType::FileInfo); });
    rejects([] { (void)make_data(nullptr, 1); });
    Bytes oversized(kBlockSize + 1, 0);
    rejects([&] { (void)make_data(oversized.data(), oversized.size()); });
    rejects([&] { (void)encode_frame({MessageType::Data, oversized}); });
    rejects([] { (void)make_error(static_cast<ErrorCode>(0), "bad"); });
    rejects([] { (void)make_error(ErrorCode::IoError, std::string(kMaxErrorTextSize + 1, 'x')); });
    rejects([] { (void)make_error(ErrorCode::IoError, std::string("a\0b", 3)); });
    rejects([] { (void)make_error(ErrorCode::IoError, std::string("\xc0\xaf", 2)); });
    rejects([] { (void)parse_file_info(make_empty(MessageType::Finish)); });

    // A frame with a valid header but illegal nested name length is rejected by next().
    auto wire = encode_frame(make_download_request("abc"));
    wire[13] = 4;
    ReceiveBuffer buffer;
    buffer.append(wire.data(), wire.size());
    rejects([&] { (void)buffer.next(); });

    auto reject_incoming = [](const Bytes& bytes) {
        ReceiveBuffer incoming;
        incoming.append(bytes.data(), bytes.size());
        rejects([&] { (void)incoming.next(); });
    };
    auto error_wire = encode_frame(make_error(ErrorCode::IoError, "abc"));
    error_wire[15] = 4; reject_incoming(error_wire); // nested text_len too large
    error_wire[15] = 2; reject_incoming(error_wire); // trailing byte
    error_wire[15] = 3;
    error_wire[16] = 0xed; error_wire[17] = 0xa0; error_wire[18] = 0x80;
    reject_incoming(error_wire); // invalid UTF-8 surrogate from the wire
}

void filename_validation() {
    check(valid_filename(u8"中文 和 spaces.txt"), "valid UTF-8 filename");
    const std::string maximum_name(kMaxFilenameSize, 'a');
    check(valid_filename(maximum_name), "maximum filename");
    check(parse_download_request(roundtrip(make_download_request(maximum_name))) == maximum_name,
          "maximum filename wire boundary");
    for (const auto& name : std::vector<std::string>{"", ".", "..", "../a", "a/b", "a\\b",
             ".lft-temp", std::string("a\0b", 3), std::string(256, 'a'),
             std::string("\xc0\xaf", 2), std::string("\xed\xa0\x80", 3),
             std::string("\xf4\x90\x80\x80", 4), std::string("\xe4\xb8", 2)}) {
        check(!valid_filename(name), "unsafe filename accepted");
        rejects([&] { (void)make_download_request(name); });
    }
}

void bounded_receive_and_compaction() {
    ReceiveBuffer buffer(kMaxFrameSize);
    const auto ready = encode_frame(make_empty(MessageType::UploadReady));
    Bytes block(kBlockSize, 0x51);
    const auto data = encode_frame(make_data(block.data(), block.size()));
    buffer.append(ready.data(), ready.size());
    buffer.append(data.data(), data.size() - ready.size());
    check(buffer.writable_bytes() == 0, "receive bound not reached");
    rejects([&] { buffer.append(data.data(), 1); });
    check(buffer.next()->type == MessageType::UploadReady, "ready frame");
    check(!buffer.has_complete_frame(), "incomplete large frame");
    buffer.append(data.data() + data.size() - ready.size(), ready.size()); // forces compaction
    check(buffer.next()->body == block, "compaction corrupts data");
    check(buffer.size() == 0 && buffer.writable_bytes() == kMaxFrameSize, "buffer not reclaimed");
    rejects<std::invalid_argument>([] { ReceiveBuffer too_small(kMaxFrameSize - 1); });
    rejects<std::invalid_argument>([] { ReceiveBuffer too_big(kReceiveLimit + 1); });
    rejects<std::invalid_argument>([&] { buffer.append(nullptr, 1); });
    buffer.append(nullptr, 0);
}

void partial_send_offsets() {
    Bytes block(kBlockSize, 0);
    for (std::size_t i = 0; i < block.size(); ++i) block[i] = static_cast<std::uint8_t>(i * 17);
    const auto frame = make_data(block.data(), block.size());
    const auto expected = encode_frame(frame);
    SendBuffer buffer;
    buffer.load(frame);
    rejects<std::logic_error>([&] { buffer.load(frame); });
    rejects<std::out_of_range>([&] { buffer.consume(buffer.remaining() + 1); });
    Bytes sent;
    while (!buffer.empty()) {
        const auto* before = buffer.data();
        const auto offset = buffer.offset();
        // Simulated EINTR/EAGAIN: caller makes no consume() call.
        check(buffer.data() == before && buffer.offset() == offset, "retry changed send state");
        const auto count = std::min<std::size_t>(137, buffer.remaining());
        sent.insert(sent.end(), buffer.data(), buffer.data() + count);
        buffer.consume(count);
    }
    check(sent == expected, "partial sends lost or duplicated bytes");
    check(buffer.data() == nullptr && buffer.remaining() == 0, "drained send buffer");
    buffer.consume(0);
    rejects([&] { buffer.load({MessageType::FileInfo, {}}); });
    check(buffer.empty() && buffer.data() == nullptr, "failed load changes drained state");
    buffer.load(make_empty(MessageType::Finish));
    buffer.consume(kHeaderSize);
    check(buffer.empty(), "send buffer reuse");
}

void deterministic_fragment_stress() {
    Bytes stream;
    std::vector<Frame> expected;
    std::mt19937 random(20261125);
    for (unsigned i = 0; i < 200; ++i) {
        Bytes block(1 + random() % 1024);
        for (auto& byte : block) byte = static_cast<std::uint8_t>(random());
        expected.push_back(make_data(block.data(), block.size()));
        const auto wire = encode_frame(expected.back());
        stream.insert(stream.end(), wire.begin(), wire.end());
    }
    ReceiveBuffer buffer;
    std::size_t pos = 0;
    std::size_t index = 0;
    while (pos < stream.size()) {
        const auto count = std::min<std::size_t>(1 + random() % 4096, stream.size() - pos);
        buffer.append(stream.data() + pos, count);
        pos += count;
        while (auto frame = buffer.next()) {
            check(index < expected.size() && frame->body == expected[index].body, "fragment stress mismatch");
            ++index;
        }
    }
    check(index == expected.size(), "fragment stress missing frames");
    buffer.require_frame_boundary();
}

} // namespace

int main() {
    static_assert(!std::is_copy_constructible<ReceiveBuffer>::value, "connection-local buffer");
    static_assert(!std::is_move_constructible<ReceiveBuffer>::value, "stable parsing state");
    static_assert(!std::is_copy_constructible<SendBuffer>::value, "connection-local buffer");
    static_assert(!std::is_move_constructible<SendBuffer>::value, "stable sending state");
    const std::vector<std::pair<const char*, std::function<void()>>> tests{
        {"golden network-order bytes", golden_bytes},
        {"all message types and size boundaries", all_message_types},
        {"fragmented/coalesced frames and EOF", fragmented_and_coalesced},
        {"malformed frame rejection", malformed_frames},
        {"filename and UTF-8 validation", filename_validation},
        {"receive hard limit and compaction", bounded_receive_and_compaction},
        {"partial-send offset simulation", partial_send_offsets},
        {"deterministic fragment stress", deterministic_fragment_stress}
    };
    std::size_t passed = 0;
    for (const auto& test : tests) {
        try { test.second(); ++passed; std::cout << "[PASS] " << test.first << '\n'; }
        catch (const std::exception& error) {
            std::cerr << "[FAIL] " << test.first << ": " << error.what() << '\n';
            return 1;
        }
    }
    std::cout << passed << " test groups passed\n";
    return 0;
}
