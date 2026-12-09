#include "lft/protocol.hpp"

#include <utility>

namespace lft {
namespace {

void require(bool condition, const char* message) {
    if (!condition) throw ProtocolError(message);
}

bool valid_utf8(const std::string& text) noexcept {
    std::size_t i = 0;
    while (i < text.size()) {
        const auto first = static_cast<unsigned char>(text[i++]);
        if (first <= 0x7f) continue;
        std::uint32_t code = 0;
        std::uint32_t minimum = 0;
        std::size_t count = 0;
        if (first >= 0xc2 && first <= 0xdf) {
            code = first & 0x1fU; minimum = 0x80; count = 1;
        } else if (first >= 0xe0 && first <= 0xef) {
            code = first & 0x0fU; minimum = 0x800; count = 2;
        } else if (first >= 0xf0 && first <= 0xf4) {
            code = first & 0x07U; minimum = 0x10000; count = 3;
        } else return false;
        if (count > text.size() - i) return false;
        for (std::size_t j = 0; j < count; ++j) {
            const auto next = static_cast<unsigned char>(text[i++]);
            if ((next & 0xc0U) != 0x80U) return false;
            code = (code << 6U) | (next & 0x3fU);
        }
        if (code < minimum || code > 0x10ffff ||
            (code >= 0xd800 && code <= 0xdfff)) return false;
    }
    return true;
}

bool known_type(MessageType type) noexcept {
    switch (type) {
    case MessageType::UploadRequest: case MessageType::UploadReady:
    case MessageType::DownloadRequest: case MessageType::FileInfo:
    case MessageType::Data: case MessageType::ListRequest:
    case MessageType::ListEntry: case MessageType::Finish:
    case MessageType::Error: return true;
    }
    return false;
}

bool known_error(ErrorCode code) noexcept {
    const auto value = static_cast<std::uint16_t>(code);
    return value >= 1 && value <= 9;
}

void put_integer(Bytes& out, std::uint64_t value, unsigned width) {
    for (unsigned i = width; i > 0; --i) {
        out.push_back(static_cast<std::uint8_t>(value >> ((i - 1U) * 8U)));
    }
}

class Reader {
public:
    Reader(const std::uint8_t* data, std::size_t size) : data_(data), size_(size) {
        require(size == 0 || data != nullptr, "null input");
    }
    std::uint64_t integer(unsigned width) {
        require(width <= size_ - pos_, "truncated integer");
        std::uint64_t value = 0;
        for (unsigned i = 0; i < width; ++i) value = (value << 8U) | data_[pos_++];
        return value;
    }
    std::string string(std::size_t size) {
        require(size <= size_ - pos_, "truncated string");
        if (size == 0) return {};
        std::string value(reinterpret_cast<const char*>(data_ + pos_), size);
        pos_ += size;
        return value;
    }
    void finish() const { require(pos_ == size_, "unexpected trailing bytes"); }
private:
    const std::uint8_t* data_;
    std::size_t size_;
    std::size_t pos_ = 0;
};

std::string read_name(Reader& reader) {
    const auto length = static_cast<std::size_t>(reader.integer(2));
    require(length > 0 && length <= kMaxFilenameSize, "invalid filename length");
    auto name = reader.string(length);
    require(valid_filename(name), "invalid filename");
    return name;
}

void put_name(Bytes& body, const std::string& name) {
    require(valid_filename(name), "invalid filename");
    put_integer(body, name.size(), 2);
    body.insert(body.end(), name.begin(), name.end());
}

NamedFile read_named_file(const Frame& frame) {
    Reader reader(frame.body.data(), frame.body.size());
    const auto size = reader.integer(8);
    auto name = read_name(reader);
    reader.finish();
    return {size, std::move(name)};
}

Frame make_named_file(MessageType type, const std::string& name, std::uint64_t size) {
    Frame frame{type, {}};
    put_integer(frame.body, size, 8);
    put_name(frame.body, name);
    return frame;
}

} // namespace

bool valid_filename(const std::string& name) noexcept {
    return !name.empty() && name.size() <= kMaxFilenameSize &&
        name != "." && name != ".." && name.compare(0, 5, ".lft-") != 0 &&
        name.find('/') == std::string::npos &&
        name.find('\\') == std::string::npos &&
        name.find('\0') == std::string::npos && valid_utf8(name);
}

Header decode_header(const std::uint8_t* data, std::size_t size) {
    require(size >= kHeaderSize, "truncated header");
    Reader reader(data, kHeaderSize);
    require(reader.integer(4) == kMagic, "invalid magic");
    require(reader.integer(2) == kVersion, "unsupported version");
    const auto type = static_cast<MessageType>(reader.integer(2));
    const auto length = static_cast<std::uint32_t>(reader.integer(4));
    require(known_type(type), "unknown message type");
    require(length <= kMaxBodySize, "body exceeds limit");
    // Reject impossible lengths before waiting for or allocating a body.
    switch (type) {
    case MessageType::UploadRequest: case MessageType::ListEntry:
        require(length >= 11 && length <= 10 + kMaxFilenameSize, "invalid named-file length");
        break;
    case MessageType::DownloadRequest:
        require(length >= 3 && length <= 2 + kMaxFilenameSize, "invalid request length");
        break;
    case MessageType::FileInfo: require(length == 8, "invalid file-info length"); break;
    case MessageType::Data: require(length > 0, "empty data block"); break;
    case MessageType::Error:
        require(length >= 4 && length <= 4 + kMaxErrorTextSize, "invalid error length");
        break;
    case MessageType::UploadReady: case MessageType::ListRequest: case MessageType::Finish:
        require(length == 0, "expected empty body"); break;
    }
    return {type, length};
}

void validate_frame(const Frame& frame) {
    require(known_type(frame.type), "unknown message type");
    require(frame.body.size() <= kMaxBodySize, "body exceeds limit");
    switch (frame.type) {
    case MessageType::UploadRequest: case MessageType::ListEntry:
        (void)read_named_file(frame); break;
    case MessageType::DownloadRequest: {
        Reader reader(frame.body.data(), frame.body.size());
        (void)read_name(reader); reader.finish(); break;
    }
    case MessageType::FileInfo: require(frame.body.size() == 8, "invalid file-info length"); break;
    case MessageType::Data: require(!frame.body.empty(), "empty data block"); break;
    case MessageType::UploadReady: case MessageType::ListRequest: case MessageType::Finish:
        require(frame.body.empty(), "expected empty body"); break;
    case MessageType::Error: {
        Reader reader(frame.body.data(), frame.body.size());
        const auto code = static_cast<ErrorCode>(reader.integer(2));
        require(known_error(code), "unknown error code");
        const auto size = static_cast<std::size_t>(reader.integer(2));
        require(size <= kMaxErrorTextSize, "error text exceeds limit");
        const auto text = reader.string(size);
        require(valid_utf8(text) && text.find('\0') == std::string::npos, "invalid error text");
        reader.finish(); break;
    }
    }
}

Bytes encode_frame(const Frame& frame) {
    validate_frame(frame);
    Bytes out;
    out.reserve(kHeaderSize + frame.body.size());
    put_integer(out, kMagic, 4);
    put_integer(out, kVersion, 2);
    put_integer(out, static_cast<std::uint16_t>(frame.type), 2);
    put_integer(out, frame.body.size(), 4);
    out.insert(out.end(), frame.body.begin(), frame.body.end());
    return out;
}

Frame make_upload_request(const std::string& name, std::uint64_t size) {
    return make_named_file(MessageType::UploadRequest, name, size);
}
NamedFile parse_upload_request(const Frame& frame) {
    require(frame.type == MessageType::UploadRequest, "expected upload request");
    validate_frame(frame); return read_named_file(frame);
}
Frame make_download_request(const std::string& name) {
    Frame frame{MessageType::DownloadRequest, {}};
    put_name(frame.body, name); return frame;
}
std::string parse_download_request(const Frame& frame) {
    require(frame.type == MessageType::DownloadRequest, "expected download request");
    validate_frame(frame);
    Reader reader(frame.body.data(), frame.body.size());
    return read_name(reader);
}
Frame make_file_info(std::uint64_t size) {
    Frame frame{MessageType::FileInfo, {}};
    put_integer(frame.body, size, 8); return frame;
}
std::uint64_t parse_file_info(const Frame& frame) {
    require(frame.type == MessageType::FileInfo, "expected file info");
    validate_frame(frame);
    Reader reader(frame.body.data(), frame.body.size());
    return reader.integer(8);
}
Frame make_data(const std::uint8_t* data, std::size_t size) {
    require(data != nullptr && size > 0 && size <= kBlockSize, "invalid data block");
    return {MessageType::Data, Bytes(data, data + size)};
}
Frame make_list_entry(const std::string& name, std::uint64_t size) {
    return make_named_file(MessageType::ListEntry, name, size);
}
NamedFile parse_list_entry(const Frame& frame) {
    require(frame.type == MessageType::ListEntry, "expected list entry");
    validate_frame(frame); return read_named_file(frame);
}
Frame make_empty(MessageType type) {
    Frame frame{type, {}}; validate_frame(frame); return frame;
}
Frame make_error(ErrorCode code, const std::string& text) {
    require(text.size() <= kMaxErrorTextSize, "error text exceeds limit");
    Frame frame{MessageType::Error, {}};
    put_integer(frame.body, static_cast<std::uint16_t>(code), 2);
    put_integer(frame.body, text.size(), 2);
    frame.body.insert(frame.body.end(), text.begin(), text.end());
    validate_frame(frame); return frame;
}
RemoteError parse_error(const Frame& frame) {
    require(frame.type == MessageType::Error, "expected error");
    validate_frame(frame);
    Reader reader(frame.body.data(), frame.body.size());
    const auto code = static_cast<ErrorCode>(reader.integer(2));
    const auto size = static_cast<std::size_t>(reader.integer(2));
    return {code, reader.string(size)};
}

} // namespace lft
