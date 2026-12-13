#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <sodium.h>
#include <span>
#include <string>
#include <string_view>

namespace peyvand::storage {

using Hash = std::array<uint8_t, crypto_hash_sha256_BYTES>;

class Sha256 {
  public:
    Sha256() {
        crypto_hash_sha256_init(&state_);
    }

    // Streaming: feed data in pieces, then call finish().
    void update(std::span<const uint8_t> data) {
        crypto_hash_sha256_update(&state_, data.data(), data.size());
    }

    // Returns the digest and resets the object so it can be reused.
    [[nodiscard]] Hash finish() {
        Hash h;
        crypto_hash_sha256_final(&state_, h.data());
        crypto_hash_sha256_init(&state_);
        return h;
    }

    // One-shot: hash a single buffer.
    [[nodiscard]] static Hash hash(std::span<const uint8_t> data) {
        Hash h;
        crypto_hash_sha256(h.data(), data.data(), data.size());
        return h;
    }

    // Lowercase hex, 64 characters.
    [[nodiscard]] static std::string toHex(const Hash& h) {
        std::string out(h.size() * 2 + 1, '\0');
        sodium_bin2hex(out.data(), out.size(), h.data(), h.size());
        out.pop_back(); // drop the terminating NUL
        return out;
    }

    // nullopt unless the input is exactly 64 valid hex characters.
    [[nodiscard]] static std::optional<Hash> fromHex(std::string_view hex) {
        Hash h;
        size_t written = 0;
        if (hex.size() != h.size() * 2 ||
            sodium_hex2bin(h.data(), h.size(), hex.data(), hex.size(), nullptr, &written,
                           nullptr) != 0 ||
            written != h.size())
            return std::nullopt;
        return h;
    }

  private:
    crypto_hash_sha256_state state_;
};

inline Hash sha256(std::span<const uint8_t> data) {
    return Sha256::hash(data);
}

inline std::string toHex(const Hash& hash) {
    return Sha256::toHex(hash);
}

inline std::optional<Hash> hashFromHex(std::string_view hex) {
    return Sha256::fromHex(hex);
}

} // namespace peyvand::storage
