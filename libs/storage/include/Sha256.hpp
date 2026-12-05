#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace peyvand::storage {

using Hash = std::array<uint8_t, 32>;

// Hashes data in pieces. Use this when the data is too big to hold in memory at once.
class Sha256 {
  public:
    Sha256();
    ~Sha256();
    Sha256(const Sha256&) = delete;
    Sha256& operator=(const Sha256&) = delete;

    void update(std::span<const uint8_t> data);
    Hash finish();

  private:
    // Keeps OpenSSL out of this header, so other code never needs OpenSSL headers.
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// Hashes a block of data in one call.
Hash sha256(std::span<const uint8_t> data);

// Lowercase hex text of a hash, 64 characters.
std::string toHex(const Hash& hash);

// Parses 64 hex characters (either case) back into a hash. Empty if the text is not valid.
std::optional<Hash> hashFromHex(const std::string& text);

} // namespace peyvand::storage
