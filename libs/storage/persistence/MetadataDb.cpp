#include "MetadataDb.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>
#include <tuple>

namespace peyvand::storage {

namespace {

constexpr int kSchemaVersion = 2;

void bindHash(SQLite::Statement& q, int pos, const Hash& hash) {
    q.bind(pos, hash.data(), static_cast<int>(hash.size()));
}

template <size_t N> std::array<uint8_t, N> readBlob(const SQLite::Column& column) {
    if (column.getBytes() != static_cast<int>(N)) {
        throw std::runtime_error("corrupt blob in database");
    }
    std::array<uint8_t, N> out{};
    std::memcpy(out.data(), column.getBlob(), N);
    return out;
}

} // namespace

MetadataDb::MetadataDb(const std::filesystem::path& file) :
    db_(file.string(), SQLite::OPEN_READWRITE | SQLite::OPEN_CREATE) {
    db_.exec("PRAGMA synchronous = FULL");
    migrate();
}

void MetadataDb::migrate() {
    int version = db_.execAndGet("PRAGMA user_version").getInt();
    if (version > kSchemaVersion) {
        throw std::runtime_error("database was created by a newer version");
    }
    if (version == kSchemaVersion) { return; }
    std::vector<std::tuple<Hash, FileManifest, FileState, std::vector<uint32_t>>> legacy;
    SQLite::Statement exists(db_,
                             "SELECT 1 FROM sqlite_master WHERE type='table' AND name='files'");
    if (version == 1 && exists.executeStep()) {
        SQLite::Statement files(db_,
                                "SELECT file_id, name, file_size, chunk_size, chunk_count, state "
                                "FROM files ORDER BY file_id");
        while (files.executeStep()) {
            Hash oldId = readBlob<32>(files.getColumn(0));
            FileManifest manifest;
            manifest.contentHash = oldId;
            manifest.name = files.getColumn(1).getString();
            manifest.fileSize = static_cast<uint64_t>(files.getColumn(2).getInt64());
            manifest.chunkSize = static_cast<uint32_t>(files.getColumn(3).getInt64());
            const int64_t count = files.getColumn(4).getInt64();
            const FileState state = static_cast<FileState>(files.getColumn(5).getInt());
            SQLite::Statement chunks(db_, "SELECT hash FROM chunks WHERE file_id = ? ORDER BY idx");
            bindHash(chunks, 1, oldId);
            while (chunks.executeStep()) {
                manifest.chunkHashes.push_back(readBlob<32>(chunks.getColumn(0)));
            }
            std::vector<uint32_t> local;
            SQLite::Statement localQuery(
                db_, "SELECT idx FROM local_chunks WHERE file_id = ? ORDER BY idx");
            bindHash(localQuery, 1, oldId);
            while (localQuery.executeStep()) {
                local.push_back(static_cast<uint32_t>(localQuery.getColumn(0).getInt64()));
            }
            if (count < 0 || static_cast<int64_t>(manifest.chunkCount()) != count) { continue; }
            manifest.fileId = manifest.computeId();
            if (manifest.isConsistent()) {
                legacy.emplace_back(oldId, std::move(manifest), state, std::move(local));
            }
        }
    }

    SQLite::Transaction transaction(db_);
    db_.exec("CREATE TABLE IF NOT EXISTS file_manifests (file_id BLOB PRIMARY KEY, "
             "content_hash BLOB NOT NULL, name TEXT NOT NULL, file_size INTEGER NOT NULL, "
             "chunk_size INTEGER NOT NULL, chunk_count INTEGER NOT NULL, "
             "chunk_hashes BLOB NOT NULL, state INTEGER NOT NULL)");
    db_.exec("CREATE TABLE IF NOT EXISTS local_chunk_records (file_id BLOB NOT NULL, "
             "idx INTEGER NOT NULL, PRIMARY KEY (file_id, idx))");
    for (const auto& [oldId, manifest, state, localIndexes] : legacy) {
        (void)oldId;
        std::string hashes;
        for (const Hash& hash : manifest.chunkHashes) {
            hashes.append(reinterpret_cast<const char*>(hash.data()), hash.size());
        }
        SQLite::Statement insert(
            db_, "INSERT OR IGNORE INTO file_manifests (file_id, content_hash, name, file_size, "
                 "chunk_size, chunk_count, chunk_hashes, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
        bindHash(insert, 1, manifest.fileId);
        bindHash(insert, 2, manifest.contentHash);
        insert.bind(3, manifest.name);
        insert.bind(4, static_cast<int64_t>(manifest.fileSize));
        insert.bind(5, static_cast<int64_t>(manifest.chunkSize));
        insert.bind(6, static_cast<int64_t>(manifest.chunkCount()));
        insert.bind(7, hashes.data(), static_cast<int>(hashes.size()));
        insert.bind(8, static_cast<int>(state));
        insert.exec();
        for (uint32_t index : localIndexes) {
            SQLite::Statement local(db_, "INSERT OR IGNORE INTO local_chunk_records (file_id, idx) "
                                         "VALUES (?, ?)");
            bindHash(local, 1, manifest.fileId);
            local.bind(2, static_cast<int64_t>(index));
            local.exec();
        }
    }
    db_.exec("PRAGMA user_version = 2");
    transaction.commit();
}

int MetadataDb::schemaVersion() const {
    return db_.execAndGet("PRAGMA user_version").getInt();
}

bool MetadataDb::addFile(const FileManifest& manifest, FileState state) {
    if (!manifest.isConsistent()) { throw std::invalid_argument("manifest is not consistent"); }
    SQLite::Transaction transaction(db_);

    SQLite::Statement exists(db_, "SELECT 1 FROM file_manifests WHERE file_id = ?");
    bindHash(exists, 1, manifest.fileId);
    if (exists.executeStep()) { return false; }

    std::string hashes;
    hashes.reserve(manifest.chunkHashes.size() * Hash{}.size());
    for (const Hash& hash : manifest.chunkHashes) {
        hashes.append(reinterpret_cast<const char*>(hash.data()), hash.size());
    }
    SQLite::Statement insertFile(
        db_, "INSERT INTO file_manifests (file_id, content_hash, name, file_size, chunk_size, "
             "chunk_count, chunk_hashes, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
    bindHash(insertFile, 1, manifest.fileId);
    bindHash(insertFile, 2, manifest.contentHash);
    insertFile.bind(3, manifest.name);
    insertFile.bind(4, static_cast<int64_t>(manifest.fileSize));
    insertFile.bind(5, static_cast<int64_t>(manifest.chunkSize));
    insertFile.bind(6, static_cast<int64_t>(manifest.chunkCount()));
    insertFile.bind(7, hashes.data(), static_cast<int>(hashes.size()));
    insertFile.bind(8, static_cast<int>(state));
    insertFile.exec();
    transaction.commit();
    return true;
}

bool MetadataDb::hasFile(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT 1 FROM file_manifests WHERE file_id = ?");
    bindHash(q, 1, fileId);
    return q.executeStep();
}

std::optional<FileManifest> MetadataDb::getManifest(const Hash& fileId) const {
    SQLite::Statement f(db_, "SELECT content_hash, name, file_size, chunk_size, chunk_count, "
                             "chunk_hashes FROM file_manifests"
                             " WHERE file_id = ?");
    bindHash(f, 1, fileId);
    if (!f.executeStep()) { return std::nullopt; }
    FileManifest manifest;
    manifest.fileId = fileId;
    manifest.contentHash = readBlob<32>(f.getColumn(0));
    manifest.name = f.getColumn(1).getString();
    manifest.fileSize = static_cast<uint64_t>(f.getColumn(2).getInt64());
    manifest.chunkSize = static_cast<uint32_t>(f.getColumn(3).getInt64());
    const int64_t expectedCount = f.getColumn(4).getInt64();
    const SQLite::Column hashes = f.getColumn(5);
    if (expectedCount < 0 || hashes.getBytes() != expectedCount * 32) {
        throw std::runtime_error("corrupt manifest in database");
    }
    const auto* data = static_cast<const uint8_t*>(hashes.getBlob());
    manifest.chunkHashes.resize(static_cast<size_t>(expectedCount));
    for (size_t i = 0; i < manifest.chunkHashes.size(); ++i) {
        std::memcpy(manifest.chunkHashes[i].data(), data + i * 32, 32);
    }
    if (!manifest.isConsistent()) { throw std::runtime_error("corrupt manifest in database"); }
    return manifest;
}

std::optional<uint32_t> MetadataDb::chunkCount(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT chunk_count FROM file_manifests WHERE file_id = ?");
    bindHash(q, 1, fileId);
    if (!q.executeStep()) { return std::nullopt; }
    return static_cast<uint32_t>(q.getColumn(0).getInt64());
}

std::optional<FileState> MetadataDb::getState(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT state FROM file_manifests WHERE file_id = ?");
    bindHash(q, 1, fileId);
    if (!q.executeStep()) { return std::nullopt; }
    return static_cast<FileState>(q.getColumn(0).getInt());
}

void MetadataDb::setState(const Hash& fileId, FileState state) {
    SQLite::Statement q(db_, "UPDATE file_manifests SET state = ? WHERE file_id = ?");
    q.bind(1, static_cast<int>(state));
    bindHash(q, 2, fileId);
    q.exec();
}

std::vector<Hash> MetadataDb::listFiles(std::optional<FileState> state) const {
    std::vector<Hash> ids;
    if (state) {
        SQLite::Statement q(db_,
                            "SELECT file_id FROM file_manifests WHERE state = ? ORDER BY file_id");
        q.bind(1, static_cast<int>(*state));
        while (q.executeStep()) {
            ids.push_back(readBlob<32>(q.getColumn(0)));
        }
    } else {
        SQLite::Statement q(db_, "SELECT file_id FROM file_manifests ORDER BY file_id");
        while (q.executeStep()) {
            ids.push_back(readBlob<32>(q.getColumn(0)));
        }
    }
    return ids;
}

void MetadataDb::removeFile(const Hash& fileId) {
    SQLite::Transaction transaction(db_);
    for (const char* sql : {"DELETE FROM file_manifests WHERE file_id = ?",
                            "DELETE FROM local_chunk_records WHERE file_id = ?"}) {
        SQLite::Statement q(db_, sql);
        bindHash(q, 1, fileId);
        q.exec();
    }
    transaction.commit();
}

void MetadataDb::markLocal(const Hash& fileId, uint32_t index) {
    SQLite::Statement q(db_,
                        "INSERT OR IGNORE INTO local_chunk_records (file_id, idx) VALUES (?, ?)");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    q.exec();
}

void MetadataDb::unmarkLocal(const Hash& fileId, uint32_t index) {
    SQLite::Statement q(db_, "DELETE FROM local_chunk_records WHERE file_id = ? AND idx = ?");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    q.exec();
}

bool MetadataDb::hasLocal(const Hash& fileId, uint32_t index) const {
    SQLite::Statement q(db_, "SELECT 1 FROM local_chunk_records WHERE file_id = ? AND idx = ?");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    return q.executeStep();
}

std::vector<uint32_t> MetadataDb::localChunks(const Hash& fileId) const {
    std::vector<uint32_t> indexes;
    SQLite::Statement q(db_, "SELECT idx FROM local_chunk_records WHERE file_id = ? ORDER BY idx");
    bindHash(q, 1, fileId);
    while (q.executeStep()) {
        indexes.push_back(static_cast<uint32_t>(q.getColumn(0).getInt64()));
    }
    return indexes;
}

std::vector<Hash> MetadataDb::localFiles() const {
    std::vector<Hash> ids;
    SQLite::Statement q(db_, "SELECT DISTINCT file_id FROM local_chunk_records ORDER BY file_id");
    while (q.executeStep()) {
        ids.push_back(readBlob<32>(q.getColumn(0)));
    }
    return ids;
}

} // namespace peyvand::storage
