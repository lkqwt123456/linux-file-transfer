#include "lft/storage.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

namespace {
using namespace lft;
namespace fs = std::filesystem;

void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

template<class Function>
void expect_error(ErrorCode expected, Function&& function) {
    try { function(); }
    catch (const TransferError& error) {
        check(error.code() == expected, "unexpected TransferError code");
        return;
    }
    throw std::runtime_error("expected TransferError");
}

class TestDirectory {
public:
    TestDirectory() {
        char pattern[] = "/tmp/lft-storage-tests-XXXXXX";
        const char* created = ::mkdtemp(pattern);
        check(created != nullptr, "mkdtemp failed");
        path = created;
        root = open_root(path);
    }
    ~TestDirectory() {
        root.reset();
        std::error_code error;
        fs::remove_all(path, error);
    }
    TestDirectory(const TestDirectory&) = delete;
    TestDirectory& operator=(const TestDirectory&) = delete;

    std::size_t temporary_count() const {
        std::size_t count = 0;
        for (const auto& entry : fs::directory_iterator(path)) {
            if (entry.path().filename().string().compare(0, 5, ".lft-") == 0) ++count;
        }
        return count;
    }
    std::string path;
    UniqueFd root;
};

void put(int root, const std::string& name, const Bytes& bytes = {}) {
    TempFile file(root, name);
    write_file_all(file.fd(), bytes.data(), bytes.size());
    file.commit();
}

Bytes get(int root, const std::string& name) {
    auto file = open_regular_at(root, name);
    Bytes result;
    for (;;) {
        const auto chunk = read_file_chunk(file.fd.get(), kBlockSize);
        result.insert(result.end(), chunk.begin(), chunk.end());
        if (chunk.empty()) return result;
    }
}

std::set<std::string> scan(DirectoryCursor& cursor, std::size_t budget = 1) {
    std::set<std::string> names;
    for (;;) {
        auto item = cursor.next(budget);
        if (item.state == ScanState::End) return names;
        if (item.state == ScanState::Entry)
            check(names.insert(item.file.name).second, "cursor returned duplicate");
    }
}

void normal_commit_and_binary() {
    TestDirectory directory;
    Bytes bytes(2 * kBlockSize + 13);
    for (std::size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<std::uint8_t>(i % 256);
    {
        TempFile file(directory.root.get(), "binary.dat");
        check(directory.temporary_count() == 1, "temporary name not created");
        check(!fs::exists(fs::path(directory.path) / "binary.dat"), "early publish");
        struct stat status {};
        check(::fstat(file.fd(), &status) == 0, "stat temporary");
        check((status.st_mode & 0777) == 0600, "unsafe temporary permissions");
        check((::fcntl(file.fd(), F_GETFD) & FD_CLOEXEC) != 0, "temporary CLOEXEC");
        write_file_all(file.fd(), bytes.data(), bytes.size());
        check(regular_file_size(file.fd()) == bytes.size(), "temporary size");
        file.commit();
        check(file.fd() == -1, "commit must close descriptor");
        check(directory.temporary_count() == 0, "commit left temporary name");
        expect_error(ErrorCode::InvalidState, [&] { file.commit(); });
    }
    auto opened = open_regular_at(directory.root.get(), "binary.dat");
    check(opened.size == bytes.size(), "download size");
    check((::fcntl(opened.fd.get(), F_GETFD) & FD_CLOEXEC) != 0, "download CLOEXEC");
    check(get(directory.root.get(), "binary.dat") == bytes, "binary round trip");
    check(read_file_chunk(opened.fd.get(), 0).empty(), "zero-sized read");
    expect_error(ErrorCode::InvalidRequest, [&] {
        (void)read_file_chunk(opened.fd.get(), kBlockSize + 1);
    });
    expect_error(ErrorCode::InvalidRequest, [&] { write_file_all(opened.fd.get(), nullptr, 1); });
    put(directory.root.get(), "empty");
    check(open_regular_at(directory.root.get(), "empty").size == 0, "empty file size");
    check(get(directory.root.get(), "empty").empty(), "empty file round trip");
}

void destruction_and_moves() {
    TestDirectory directory;
    {
        TempFile abandoned(directory.root.get(), "abandoned");
        write_file_all(abandoned.fd(), nullptr, 0);
        check(directory.temporary_count() == 1, "abandoned temporary absent");
    }
    check(directory.temporary_count() == 0, "destructor leaked temporary");
    check(!fs::exists(fs::path(directory.path) / "abandoned"), "destructor published file");
    {
        TempFile original(directory.root.get(), "moved");
        const int raw = original.fd();
        TempFile moved(std::move(original));
        check(original.fd() == -1 && moved.fd() == raw, "move constructor ownership");
        expect_error(ErrorCode::InvalidState, [&] { original.commit(); });
        TempFile replacement(directory.root.get(), "discarded");
        check(directory.temporary_count() == 2, "two temporaries expected");
        replacement = std::move(moved);
        check(moved.fd() == -1 && replacement.fd() == raw, "move assignment ownership");
        check(directory.temporary_count() == 1, "move assignment failed old cleanup");
        TempFile& alias = replacement;
        replacement = std::move(alias);
        check(replacement.fd() == raw, "self move damaged owner");
        replacement.commit();
    }
    check(fs::exists(fs::path(directory.path) / "moved"), "moved commit absent");
    check(!fs::exists(fs::path(directory.path) / "discarded"), "move target published old file");
    check(directory.temporary_count() == 0, "move leaked temporary");

    // 对调用者借入的 rootfd 进行复制，关闭原 fd 后仍可提交和清理。
    {
        TempFile retained(directory.root.get(), "retained");
        directory.root.reset();
        retained.commit();
    }
    check(fs::exists(fs::path(directory.path) / "retained"), "root lifetime not retained");
    directory.root = open_root(directory.path);
    {
        TempFile retained(directory.root.get(), "uncommitted");
        directory.root.reset();
    }
    check(directory.temporary_count() == 0, "root lifetime cleanup failed");
}

void no_replace_race() {
    TestDirectory directory;
    const Bytes first_bytes{0, 1, 0xff};
    const Bytes second_bytes{9, 8};
    {
        // 两者的存在性预检都发生在首次发布之前，模拟并发上传的提交竞争。
        TempFile first(directory.root.get(), "same");
        TempFile second(directory.root.get(), "same");
        check(directory.temporary_count() == 2, "temporary names collided");
        write_file_all(first.fd(), first_bytes.data(), first_bytes.size());
        write_file_all(second.fd(), second_bytes.data(), second_bytes.size());
        first.commit();
        expect_error(ErrorCode::AlreadyExists, [&] { second.commit(); });
        check(second.fd() == -1, "failed commit did not close file");
        check(directory.temporary_count() == 0, "failed commit did not clean temporary");
        check(get(directory.root.get(), "same") == first_bytes, "loser overwrote winner");
    }
    // 反向提交顺序也只能有一个胜者。
    TempFile first(directory.root.get(), "reverse");
    TempFile second(directory.root.get(), "reverse");
    write_file_all(second.fd(), second_bytes.data(), second_bytes.size());
    second.commit();
    expect_error(ErrorCode::AlreadyExists, [&] { first.commit(); });
    check(get(directory.root.get(), "reverse") == second_bytes, "reverse loser overwrote winner");
}

void unsafe_entries_and_names() {
    TestDirectory directory;
    put(directory.root.get(), "existing", Bytes{42});
    check(::symlinkat("existing", directory.root.get(), "symlink") == 0, "symlinkat");
    check(::symlinkat("absent", directory.root.get(), "dangling") == 0, "dangling symlinkat");
    check(::mkfifoat(directory.root.get(), "fifo", 0600) == 0, "mkfifoat");
    check(::mkdirat(directory.root.get(), "subdir", 0700) == 0, "mkdirat");
    for (const auto* name : {"existing", "symlink", "dangling", "fifo", "subdir"}) {
        expect_error(ErrorCode::AlreadyExists, [&] { TempFile denied(directory.root.get(), name); });
    }
    for (const auto* name : {"symlink", "dangling", "fifo", "subdir"}) {
        expect_error(ErrorCode::InvalidRequest, [&] {
            (void)open_regular_at(directory.root.get(), name);
        });
    }
    expect_error(ErrorCode::NotFound, [&] {
        (void)open_regular_at(directory.root.get(), "absent");
    });
    const std::string invalid_names[] = {
        "", ".", "..", "../escape", "a/b", "a\\b", ".lft-hidden",
        std::string("bad\0name", 8), std::string(256, 'x'), std::string(1, '\xff')
    };
    for (const auto& name : invalid_names) {
        expect_error(ErrorCode::InvalidRequest, [&] { TempFile denied(directory.root.get(), name); });
        expect_error(ErrorCode::InvalidRequest, [&] {
            (void)open_regular_at(directory.root.get(), name);
        });
    }
    UniqueFd device(::open("/dev/null", O_RDONLY | O_CLOEXEC));
    check(static_cast<bool>(device), "open device");
    expect_error(ErrorCode::InvalidRequest, [&] { (void)regular_file_size(device.get()); });
    auto devices = open_root("/dev");
    expect_error(ErrorCode::InvalidRequest, [&] { (void)open_regular_at(devices.get(), "null"); });
    expect_error(ErrorCode::InvalidRequest, [&] {
        (void)open_root((fs::path(directory.path) / "existing").string());
    });
    check(get(directory.root.get(), "existing") == Bytes{42}, "existing file changed");
    check(directory.temporary_count() == 0, "rejected entry leaked temporary");
}

void directory_cursor() {
    TestDirectory directory;
    put(directory.root.get(), "one", Bytes{1});
    put(directory.root.get(), "two", Bytes{2, 3});
    check(::mkdirat(directory.root.get(), "subdir", 0700) == 0, "mkdir listing");
    check(::mkfifoat(directory.root.get(), "fifo", 0600) == 0, "mkfifo listing");
    check(::symlinkat("one", directory.root.get(), "link") == 0, "symlink listing");
    check(::symlinkat("missing", directory.root.get(), "dangling") == 0, "dangling listing");
    for (const auto& name : {std::string("back\\slash"), std::string(1, '\xff')}) {
        UniqueFd raw(::openat(directory.root.get(), name.c_str(),
                              O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
        check(static_cast<bool>(raw), "create unsupported filename");
    }
    TempFile internal(directory.root.get(), "not-published");
    DirectoryCursor first(directory.root.get());
    DirectoryCursor independent(directory.root.get());
    check(first.next(0).state == ScanState::Yield, "zero budget must yield");
    const std::set<std::string> expected{"one", "two"};
    check(scan(first) == expected, "cursor included unsafe entries or omitted files");
    check(first.next().state == ScanState::End, "cursor end not stable");
    check(scan(independent, 128) == expected, "directory offsets are shared");
    DirectoryCursor surviving(directory.root.get());
    directory.root.reset();
    check(scan(surviving) == expected, "cursor root lifetime");

    TestDirectory empty;
    DirectoryCursor empty_cursor(empty.root.get());
    bool yielded = false;
    for (;;) {
        const auto state = empty_cursor.next(1).state;
        if (state == ScanState::End) break;
        check(state == ScanState::Yield, "empty directory returned entry");
        yielded = true;
    }
    check(yielded, "skipped entries did not count against budget");
}

void directory_resource_limit() {
    TestDirectory directory;
    // 内部文件也必须计入总扫描量，不能借助过滤绕过工作量上限。
    for (std::size_t i = 0; i < 10000; ++i) {
        const auto name = ".lft-limit-" + std::to_string(i);
        UniqueFd file(::openat(directory.root.get(), name.c_str(),
                               O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
        check(static_cast<bool>(file), "create scan limit entry");
    }
    DirectoryCursor cursor(directory.root.get());
    expect_error(ErrorCode::ResourceLimit, [&] {
        for (;;) {
            if (cursor.next(128).state == ScanState::End)
                throw std::runtime_error("scan limit was not enforced");
        }
    });
}

} // namespace

int main() {
    static_assert(!std::is_copy_constructible<TempFile>::value, "TempFile must not copy");
    static_assert(!std::is_copy_assignable<TempFile>::value, "TempFile must not copy");
    static_assert(std::is_nothrow_move_constructible<TempFile>::value, "safe move constructor");
    static_assert(std::is_nothrow_move_assignable<TempFile>::value, "safe move assignment");
    static_assert(!std::is_move_constructible<DirectoryCursor>::value, "cursor must not move");
    try {
        normal_commit_and_binary();
        std::cout << "[PASS] normal commit, empty and binary files\n";
        destruction_and_moves();
        std::cout << "[PASS] destructor cleanup, moves and root lifetime\n";
        no_replace_race();
        std::cout << "[PASS] competing same-name commits never overwrite\n";
        unsafe_entries_and_names();
        std::cout << "[PASS] preexisting entries, unsafe names, symlink/FIFO/device rejection\n";
        directory_cursor();
        std::cout << "[PASS] bounded independent directory cursors and entry filtering\n";
        directory_resource_limit();
        std::cout << "[PASS] directory total scan resource limit\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
