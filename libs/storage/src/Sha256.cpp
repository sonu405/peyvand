#include "Sha256.hpp"

#include <openssl/evp.h>

#include <stdexcept>

namespace peyvand::storage {

struct Sha256::Impl {
    EVP_MD_CTX* ctx = nullptr;
    bool finished = false;
};

Sha256::Sha256() : impl_(std::make_unique<Impl>()) {
    impl_->ctx = EVP_MD_CTX_new();
    if (impl_->ctx == nullptr || EVP_DigestInit_ex(impl_->ctx, EVP_sha256(), nullptr) != 1) {
        EVP_MD_CTX_free(impl_->ctx);
        throw std::runtime_error("sha256: init failed");
    }
}

Sha256::~Sha256() {
    if (impl_) {
        EVP_MD_CTX_free(impl_->ctx);
    }
}

void Sha256::update(std::span<const uint8_t> data) {
    if (impl_->finished) {
        throw std::logic_error("sha256: update after finish");
    }
    if (EVP_DigestUpdate(impl_->ctx, data.data(), data.size()) != 1) {
        throw std::runtime_error("sha256: update failed");
    }
}

Hash Sha256::finish() {
    if (impl_->finished) {
        throw std::logic_error("sha256: finish called twice");
    }
    Hash out{};
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(impl_->ctx, out.data(), &length) != 1 || length != out.size()) {
        throw std::runtime_error("sha256: finish failed");
    }
    impl_->finished = true;
    return out;
}

Hash sha256(std::span<const uint8_t> data) {
    Sha256 hasher;
    hasher.update(data);
    return hasher.finish();
}

std::string toHex(const Hash& hash) {
    static constexpr char digits[] = "0123456789abcdef";
    std::string text;
    text.reserve(hash.size() * 2);
    for (uint8_t byte : hash) {
        text.push_back(digits[byte >> 4]);
        text.push_back(digits[byte & 0x0F]);
    }
    return text;
}

std::optional<Hash> hashFromHex(const std::string& text) {
    if (text.size() != 64) {
        return std::nullopt;
    }
    auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    };
    Hash hash{};
    for (size_t i = 0; i < hash.size(); ++i) {
        int high = nibble(text[2 * i]);
        int low = nibble(text[2 * i + 1]);
        if (high < 0 || low < 0) {
            return std::nullopt;
        }
        hash[i] = static_cast<uint8_t>((high << 4) | low);
    }
    return hash;
}

} // namespace peyvand::storage
