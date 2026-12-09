#pragma once

#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace lft {

using Bytes = std::vector<std::uint8_t>;
constexpr std::uint32_t kMagic = 0x4c465431U; // ASCII LFT1
constexpr std::uint16_t kVersion = 1;
constexpr std::size_t kHeaderSize = 12;
constexpr std::size_t kBlockSize = 64 * 1024;
constexpr std::size_t kMaxBodySize = kBlockSize;
constexpr std::size_t kMaxFilenameSize = 255; // bytes, not Unicode code points
constexpr std::size_t kMaxErrorTextSize = 1024;
constexpr std::size_t kMaxFrameSize = kHeaderSize + kMaxBodySize;
constexpr std::size_t kReceiveLimit = 2 * kMaxFrameSize;

enum class MessageType : std::uint16_t {
    UploadRequest = 1,
    UploadReady = 2,
    DownloadRequest = 3,
    FileInfo = 4,
    Data = 5,
    ListRequest = 6,
    ListEntry = 7,
    Finish = 8,
    Error = 9
};

enum class ErrorCode : std::uint16_t {
    InvalidRequest = 1,
    InvalidState = 2,
    NotFound = 3,
    AlreadyExists = 4,
    PermissionDenied = 5,
    IoError = 6,
    SizeMismatch = 7,
    ResourceLimit = 8,
    InternalError = 9
};

class ProtocolError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct Header {
    MessageType type;
    std::uint32_t body_length;
};

struct Frame {
    MessageType type;
    Bytes body;
};

struct NamedFile {
    std::uint64_t size;
    std::string name;
};

struct RemoteError {
    ErrorCode code;
    std::string text;
};

// A syntactic basename check only. openat/O_NOFOLLOW/fstat belong to file I/O.
bool valid_filename(const std::string& name) noexcept;
Header decode_header(const std::uint8_t* data, std::size_t size);
void validate_frame(const Frame& frame);
Bytes encode_frame(const Frame& frame);

Frame make_upload_request(const std::string& name, std::uint64_t size);
NamedFile parse_upload_request(const Frame& frame);
Frame make_download_request(const std::string& name);
std::string parse_download_request(const Frame& frame);
Frame make_file_info(std::uint64_t size);
std::uint64_t parse_file_info(const Frame& frame);
Frame make_data(const std::uint8_t* data, std::size_t size);
Frame make_list_entry(const std::string& name, std::uint64_t size);
NamedFile parse_list_entry(const Frame& frame);
Frame make_empty(MessageType type); // UploadReady, ListRequest or Finish only
Frame make_error(ErrorCode code, const std::string& text);
RemoteError parse_error(const Frame& frame);

} // namespace lft
