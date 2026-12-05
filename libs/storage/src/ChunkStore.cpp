#include "ChunkStore.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <string>

namespace peyvand::storage {

namespace fs = std::filesystem;

namespace {

[[noreturn]] void fail(const std::string& what, int err) {
    throw std::runtime_error(what + ": " + std::strerror(err));
}

void writeAll(int fd, const uint8_t* data, size_t size) {
    size_t done = 0;
    while (done < size) {
        ssize_t n = ::write(fd, data + done, size - done);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            fail("write failed", errno);
        }
        done += static_cast<size_t>(n);
    }
}

void syncDirectory(const fs::path& dir) {
    int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (fd < 0) {
        fail("cannot open folder " + dir.string(), errno);
    }
    int result = ::fsync(fd);
    int err = errno;
    ::close(fd);
    if (result != 0) {
        fail("fsync of folder failed", err);
    }
}

} // namespace

ChunkStore::ChunkStore(fs::path root) : root_(std::move(root)) {
    fs::create_directories(root_ / "chunks");
    fs::create_directories(root_ / "tmp");
    cleanTmp();
}

fs::path ChunkStore::pathOf(const Hash& fileId, uint32_t index) const {
    return root_ / "chunks" / toHex(fileId) / (std::to_string(index) + ".chunk");
}

PutResult ChunkStore::put(const Hash& fileId, uint32_t index, const Hash& expectedHash,
                          std::span<const uint8_t> data) {
    if (sha256(data) != expectedHash) {
        return PutResult::HashMismatch;
    }

    fs::path dir = root_ / "chunks" / toHex(fileId);
    fs::create_directories(dir);

    fs::path tmpPath =
        root_ / "tmp" /
        (toHex(fileId) + "_" + std::to_string(index) + "_" + std::to_string(counter_++) + ".part");
    int fd = ::open(tmpPath.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
    if (fd < 0) {
        fail("cannot create temporary chunk file", errno);
    }
    try {
        writeAll(fd, data.data(), data.size());
        if (::fsync(fd) != 0) {
            fail("fsync of chunk failed", errno);
        }
    } catch (...) {
        ::close(fd);
        std::error_code ignored;
        fs::remove(tmpPath, ignored);
        throw;
    }
    ::close(fd);

    if (::rename(tmpPath.c_str(), pathOf(fileId, index).c_str()) != 0) {
        int err = errno;
        std::error_code ignored;
        fs::remove(tmpPath, ignored);
        fail("cannot move chunk into place", err);
    }
    syncDirectory(dir);
    syncDirectory(root_ / "chunks");
    return PutResult::Stored;
}

std::optional<std::vector<uint8_t>> ChunkStore::get(const Hash& fileId, uint32_t index) const {
    fs::path path = pathOf(fileId, index);
    std::error_code ec;
    uintmax_t size = fs::file_size(path, ec);
    if (ec) {
        return std::nullopt;
    }
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return std::nullopt;
    }
    std::vector<uint8_t> data(static_cast<size_t>(size));
    in.read(reinterpret_cast<char*>(data.data()), static_cast<std::streamsize>(data.size()));
    if (static_cast<size_t>(in.gcount()) != data.size()) {
        return std::nullopt;
    }
    return data;
}

bool ChunkStore::has(const Hash& fileId, uint32_t index) const {
    std::error_code ec;
    return fs::is_regular_file(pathOf(fileId, index), ec);
}

bool ChunkStore::remove(const Hash& fileId, uint32_t index) {
    std::error_code ec;
    return fs::remove(pathOf(fileId, index), ec);
}

void ChunkStore::removeFile(const Hash& fileId) {
    std::error_code ec;
    fs::remove_all(root_ / "chunks" / toHex(fileId), ec);
}

std::vector<uint32_t> ChunkStore::list(const Hash& fileId) const {
    std::vector<uint32_t> indexes;
    std::error_code ec;
    fs::path dir = root_ / "chunks" / toHex(fileId);
    for (fs::directory_iterator it(dir, ec), end; !ec && it != end; it.increment(ec)) {
        const fs::path& path = it->path();
        if (path.extension() != ".chunk") {
            continue;
        }
        std::string stem = path.stem().string();
        if (stem.empty() || stem.find_first_not_of("0123456789") != std::string::npos ||
            stem.size() > 9) {
            continue;
        }
        indexes.push_back(static_cast<uint32_t>(std::stoul(stem)));
    }
    std::sort(indexes.begin(), indexes.end());
    return indexes;
}

std::vector<Hash> ChunkStore::listFiles() const {
    std::vector<Hash> files;
    std::error_code ec;
    for (fs::directory_iterator it(root_ / "chunks", ec), end; !ec && it != end; it.increment(ec)) {
        if (!it->is_directory()) {
            continue;
        }
        if (auto id = hashFromHex(it->path().filename().string())) {
            files.push_back(*id);
        }
    }
    std::sort(files.begin(), files.end());
    return files;
}

size_t ChunkStore::cleanTmp() {
    size_t removed = 0;
    std::error_code ec;
    for (fs::directory_iterator it(root_ / "tmp", ec), end; !ec && it != end; it.increment(ec)) {
        std::error_code removeEc;
        if (fs::remove(it->path(), removeEc)) {
            ++removed;
        }
    }
    return removed;
}

} // namespace peyvand::storage
