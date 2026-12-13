#include "Bitfield.hpp"

#include <bit>
#include <stdexcept>

namespace peyvand::storage {

Bitfield::Bitfield(uint32_t size) : size_(size), bytes_((static_cast<size_t>(size) + 7u) / 8u, 0) {}

std::optional<Bitfield> Bitfield::fromBytes(std::string_view bytes, uint32_t size) {
    const size_t expected = (static_cast<size_t>(size) + 7u) / 8u;
    if (bytes.size() != expected) { return std::nullopt; }

    Bitfield result(size);
    for (size_t i = 0; i < expected; ++i) {
        result.bytes_[i] = static_cast<uint8_t>(bytes[i]);
    }
    if (size % 8 != 0 && !result.bytes_.empty()) {
        const uint8_t validMask = static_cast<uint8_t>(0xFFu << (8 - size % 8));
        if ((result.bytes_.back() & static_cast<uint8_t>(~validMask)) != 0) { return std::nullopt; }
    }
    return result;
}

std::string Bitfield::toBytes() const {
    return std::string(bytes_.begin(), bytes_.end());
}

void Bitfield::checkIndex(uint32_t index) const {
    if (index >= size_) { throw std::out_of_range("bitfield index out of range"); }
}

bool Bitfield::test(uint32_t index) const {
    checkIndex(index);
    return (bytes_[index / 8] & static_cast<uint8_t>(0x80u >> (index % 8))) != 0;
}

void Bitfield::set(uint32_t index) {
    checkIndex(index);
    bytes_[index / 8] |= static_cast<uint8_t>(0x80u >> (index % 8));
}

void Bitfield::clear(uint32_t index) {
    checkIndex(index);
    bytes_[index / 8] &= static_cast<uint8_t>(~(0x80u >> (index % 8)));
}

uint32_t Bitfield::count() const {
    uint32_t result = 0;
    for (uint8_t byte : bytes_) {
        result += std::popcount(byte);
    }
    return result;
}

uint32_t Bitfield::size() const {
    return size_;
}

} // namespace peyvand::storage
