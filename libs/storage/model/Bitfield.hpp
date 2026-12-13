#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace peyvand::storage {

class Bitfield {
  public:
    explicit Bitfield(uint32_t size = 0);

    static std::optional<Bitfield> fromBytes(std::string_view bytes, uint32_t size);
    std::string toBytes() const;
    bool test(uint32_t index) const;
    void set(uint32_t index);
    void clear(uint32_t index);
    uint32_t count() const;
    uint32_t size() const;

  private:
    void checkIndex(uint32_t index) const;

    uint32_t size_ = 0;
    std::vector<uint8_t> bytes_;
};

} // namespace peyvand::storage
