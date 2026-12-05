#pragma once

#include "Chunker.hpp"
#include "Placement.hpp"
#include "Sha256.hpp"

#include <SQLiteCpp/SQLiteCpp.h>

#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <vector>

namespace peyvand::storage {

enum class FileState : int {
    Publishing = 0, // chunks are still being placed, file not yet announced
    Available = 1,  // every chunk had enough confirmed copies
};

// This peer's local database (one SQLite file per peer). Four tables:
//   files            one row per known file (name, size, chunk size, state)
//   chunks           the fingerprint of every chunk of every known file (the manifest)
//   chunk_locations  which peers have CONFIRMED holding which chunk (this peer's view)
//   local_chunks     which chunks this peer itself has safely on disk
// There are no foreign keys on purpose: a peer can receive a chunk before it knows the
// manifest, so removeFile deletes from all four tables explicitly in one transaction.
class MetadataDb {
  public:
    // Opens or creates the database and brings the schema up to date (PRAGMA user_version).
    explicit MetadataDb(const std::filesystem::path& file);

    int schemaVersion() const;

    // Adds the file and all its chunk fingerprints in one transaction.
    // Returns false (changes nothing) if the file is already known.
    // Throws std::invalid_argument if the manifest is not consistent.
    bool addFile(const FileManifest& manifest, FileState state);
    bool hasFile(const Hash& fileId) const;
    std::optional<FileManifest> getManifest(const Hash& fileId) const;
    std::optional<uint32_t> chunkCount(const Hash& fileId) const;
    std::optional<FileState> getState(const Hash& fileId) const;
    void setState(const Hash& fileId, FileState state);
    std::vector<Hash> listFiles(std::optional<FileState> state = std::nullopt) const;
    void removeFile(const Hash& fileId);

    // Confirmed locations. Adding the same location twice is harmless.
    void addLocation(const Hash& fileId, uint32_t index, const PeerId& peer);
    void removeLocation(const Hash& fileId, uint32_t index, const PeerId& peer);
    // Forgets every location of one peer (it left or crashed). Returns rows removed.
    size_t removePeerLocations(const PeerId& peer);
    std::vector<PeerId> locations(const Hash& fileId, uint32_t index) const;
    std::map<uint32_t, std::vector<PeerId>> allLocations(const Hash& fileId) const;

    // Chunks this peer has itself stored.
    void markLocal(const Hash& fileId, uint32_t index);
    void unmarkLocal(const Hash& fileId, uint32_t index);
    bool hasLocal(const Hash& fileId, uint32_t index) const;
    std::vector<uint32_t> localChunks(const Hash& fileId) const;
    std::vector<Hash> localFiles() const;

  private:
    void migrate();

    mutable SQLite::Database db_;
};

} // namespace peyvand::storage
