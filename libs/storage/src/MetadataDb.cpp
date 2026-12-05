#include "MetadataDb.hpp"

#include <algorithm>
#include <cstring>
#include <stdexcept>

namespace peyvand::storage {

namespace {

constexpr int kSchemaVersion = 1;

void bindHash(SQLite::Statement& q, int pos, const Hash& hash) {
    q.bind(pos, hash.data(), static_cast<int>(hash.size()));
}

void bindPeer(SQLite::Statement& q, int pos, const PeerId& peer) {
    q.bind(pos, peer.data(), static_cast<int>(peer.size()));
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
    if (version < 1) {
        SQLite::Transaction transaction(db_);
        db_.exec("CREATE TABLE files ("
                 " file_id BLOB PRIMARY KEY,"
                 " name TEXT NOT NULL,"
                 " file_size INTEGER NOT NULL,"
                 " chunk_size INTEGER NOT NULL,"
                 " chunk_count INTEGER NOT NULL,"
                 " state INTEGER NOT NULL)");
        db_.exec("CREATE TABLE chunks ("
                 " file_id BLOB NOT NULL,"
                 " idx INTEGER NOT NULL,"
                 " hash BLOB NOT NULL,"
                 " PRIMARY KEY (file_id, idx))");
        db_.exec("CREATE TABLE chunk_locations ("
                 " file_id BLOB NOT NULL,"
                 " idx INTEGER NOT NULL,"
                 " peer_id BLOB NOT NULL,"
                 " PRIMARY KEY (file_id, idx, peer_id))");
        db_.exec("CREATE TABLE local_chunks ("
                 " file_id BLOB NOT NULL,"
                 " idx INTEGER NOT NULL,"
                 " PRIMARY KEY (file_id, idx))");
        db_.exec("PRAGMA user_version = 1");
        transaction.commit();
    }
}

int MetadataDb::schemaVersion() const {
    return db_.execAndGet("PRAGMA user_version").getInt();
}

bool MetadataDb::addFile(const FileManifest& manifest, FileState state) {
    if (!manifest.isConsistent()) {
        throw std::invalid_argument("manifest is not consistent");
    }
    SQLite::Transaction transaction(db_);

    SQLite::Statement exists(db_, "SELECT 1 FROM files WHERE file_id = ?");
    bindHash(exists, 1, manifest.fileId);
    if (exists.executeStep()) {
        return false;
    }

    SQLite::Statement insertFile(
        db_, "INSERT INTO files (file_id, name, file_size, chunk_size, chunk_count, state)"
             " VALUES (?, ?, ?, ?, ?, ?)");
    bindHash(insertFile, 1, manifest.fileId);
    insertFile.bind(2, manifest.name);
    insertFile.bind(3, static_cast<int64_t>(manifest.fileSize));
    insertFile.bind(4, static_cast<int64_t>(manifest.chunkSize));
    insertFile.bind(5, static_cast<int64_t>(manifest.chunkCount()));
    insertFile.bind(6, static_cast<int>(state));
    insertFile.exec();

    SQLite::Statement insertChunk(db_, "INSERT INTO chunks (file_id, idx, hash) VALUES (?, ?, ?)");
    for (uint32_t i = 0; i < manifest.chunkCount(); ++i) {
        insertChunk.reset();
        bindHash(insertChunk, 1, manifest.fileId);
        insertChunk.bind(2, static_cast<int64_t>(i));
        bindHash(insertChunk, 3, manifest.chunkHashes[i]);
        insertChunk.exec();
    }
    transaction.commit();
    return true;
}

bool MetadataDb::hasFile(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT 1 FROM files WHERE file_id = ?");
    bindHash(q, 1, fileId);
    return q.executeStep();
}

std::optional<FileManifest> MetadataDb::getManifest(const Hash& fileId) const {
    SQLite::Statement f(db_, "SELECT name, file_size, chunk_size, chunk_count FROM files"
                             " WHERE file_id = ?");
    bindHash(f, 1, fileId);
    if (!f.executeStep()) {
        return std::nullopt;
    }
    FileManifest manifest;
    manifest.fileId = fileId;
    manifest.name = f.getColumn(0).getString();
    manifest.fileSize = static_cast<uint64_t>(f.getColumn(1).getInt64());
    manifest.chunkSize = static_cast<uint32_t>(f.getColumn(2).getInt64());
    int64_t expectedCount = f.getColumn(3).getInt64();

    SQLite::Statement c(db_, "SELECT hash FROM chunks WHERE file_id = ? ORDER BY idx");
    bindHash(c, 1, fileId);
    while (c.executeStep()) {
        manifest.chunkHashes.push_back(readBlob<32>(c.getColumn(0)));
    }
    if (static_cast<int64_t>(manifest.chunkHashes.size()) != expectedCount ||
        !manifest.isConsistent()) {
        throw std::runtime_error("corrupt manifest in database");
    }
    return manifest;
}

std::optional<uint32_t> MetadataDb::chunkCount(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT chunk_count FROM files WHERE file_id = ?");
    bindHash(q, 1, fileId);
    if (!q.executeStep()) {
        return std::nullopt;
    }
    return static_cast<uint32_t>(q.getColumn(0).getInt64());
}

std::optional<FileState> MetadataDb::getState(const Hash& fileId) const {
    SQLite::Statement q(db_, "SELECT state FROM files WHERE file_id = ?");
    bindHash(q, 1, fileId);
    if (!q.executeStep()) {
        return std::nullopt;
    }
    return static_cast<FileState>(q.getColumn(0).getInt());
}

void MetadataDb::setState(const Hash& fileId, FileState state) {
    SQLite::Statement q(db_, "UPDATE files SET state = ? WHERE file_id = ?");
    q.bind(1, static_cast<int>(state));
    bindHash(q, 2, fileId);
    q.exec();
}

std::vector<Hash> MetadataDb::listFiles(std::optional<FileState> state) const {
    std::vector<Hash> ids;
    if (state) {
        SQLite::Statement q(db_, "SELECT file_id FROM files WHERE state = ? ORDER BY file_id");
        q.bind(1, static_cast<int>(*state));
        while (q.executeStep()) {
            ids.push_back(readBlob<32>(q.getColumn(0)));
        }
    } else {
        SQLite::Statement q(db_, "SELECT file_id FROM files ORDER BY file_id");
        while (q.executeStep()) {
            ids.push_back(readBlob<32>(q.getColumn(0)));
        }
    }
    return ids;
}

void MetadataDb::removeFile(const Hash& fileId) {
    SQLite::Transaction transaction(db_);
    for (const char* sql :
         {"DELETE FROM files WHERE file_id = ?", "DELETE FROM chunks WHERE file_id = ?",
          "DELETE FROM chunk_locations WHERE file_id = ?",
          "DELETE FROM local_chunks WHERE file_id = ?"}) {
        SQLite::Statement q(db_, sql);
        bindHash(q, 1, fileId);
        q.exec();
    }
    transaction.commit();
}

void MetadataDb::addLocation(const Hash& fileId, uint32_t index, const PeerId& peer) {
    SQLite::Statement q(db_, "INSERT OR IGNORE INTO chunk_locations (file_id, idx, peer_id)"
                             " VALUES (?, ?, ?)");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    bindPeer(q, 3, peer);
    q.exec();
}

void MetadataDb::removeLocation(const Hash& fileId, uint32_t index, const PeerId& peer) {
    SQLite::Statement q(db_, "DELETE FROM chunk_locations WHERE file_id = ? AND idx = ?"
                             " AND peer_id = ?");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    bindPeer(q, 3, peer);
    q.exec();
}

size_t MetadataDb::removePeerLocations(const PeerId& peer) {
    SQLite::Statement q(db_, "DELETE FROM chunk_locations WHERE peer_id = ?");
    bindPeer(q, 1, peer);
    return static_cast<size_t>(q.exec());
}

std::vector<PeerId> MetadataDb::locations(const Hash& fileId, uint32_t index) const {
    std::vector<PeerId> peers;
    SQLite::Statement q(db_, "SELECT peer_id FROM chunk_locations WHERE file_id = ? AND idx = ?"
                             " ORDER BY peer_id");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    while (q.executeStep()) {
        peers.push_back(readBlob<16>(q.getColumn(0)));
    }
    return peers;
}

std::map<uint32_t, std::vector<PeerId>> MetadataDb::allLocations(const Hash& fileId) const {
    std::map<uint32_t, std::vector<PeerId>> result;
    SQLite::Statement q(db_, "SELECT idx, peer_id FROM chunk_locations WHERE file_id = ?"
                             " ORDER BY idx, peer_id");
    bindHash(q, 1, fileId);
    while (q.executeStep()) {
        result[static_cast<uint32_t>(q.getColumn(0).getInt64())].push_back(
            readBlob<16>(q.getColumn(1)));
    }
    return result;
}

void MetadataDb::markLocal(const Hash& fileId, uint32_t index) {
    SQLite::Statement q(db_, "INSERT OR IGNORE INTO local_chunks (file_id, idx) VALUES (?, ?)");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    q.exec();
}

void MetadataDb::unmarkLocal(const Hash& fileId, uint32_t index) {
    SQLite::Statement q(db_, "DELETE FROM local_chunks WHERE file_id = ? AND idx = ?");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    q.exec();
}

bool MetadataDb::hasLocal(const Hash& fileId, uint32_t index) const {
    SQLite::Statement q(db_, "SELECT 1 FROM local_chunks WHERE file_id = ? AND idx = ?");
    bindHash(q, 1, fileId);
    q.bind(2, static_cast<int64_t>(index));
    return q.executeStep();
}

std::vector<uint32_t> MetadataDb::localChunks(const Hash& fileId) const {
    std::vector<uint32_t> indexes;
    SQLite::Statement q(db_, "SELECT idx FROM local_chunks WHERE file_id = ? ORDER BY idx");
    bindHash(q, 1, fileId);
    while (q.executeStep()) {
        indexes.push_back(static_cast<uint32_t>(q.getColumn(0).getInt64()));
    }
    return indexes;
}

std::vector<Hash> MetadataDb::localFiles() const {
    std::vector<Hash> ids;
    SQLite::Statement q(db_, "SELECT DISTINCT file_id FROM local_chunks ORDER BY file_id");
    while (q.executeStep()) {
        ids.push_back(readBlob<32>(q.getColumn(0)));
    }
    return ids;
}

} // namespace peyvand::storage
