#pragma once

#include "Manifest.hpp"
#include "StorageConfig.hpp"
#include "peyvand/storage.pb.h"

#include <optional>

namespace peyvand::storage {

void toProto(const FileManifest& manifest, pb::Manifest& output);
std::optional<FileManifest> fromProto(const pb::Manifest& input, const StorageConfig& config);

} // namespace peyvand::storage
