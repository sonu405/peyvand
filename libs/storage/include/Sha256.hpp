#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace peyvand::storage {

using Hash = std::array<uint8_t, 32>;

//hash data in multiple pieces
class Sha256 {
  public:
    Sha256();
    ~Sha256();
    Sha256(const Sha256&) = delete;
    Sha256& operator=(const Sha256&) = delete;

    void update(std::span<const uint8_t> data);
    Hash finish();

  private:
    //hide openssl types from this header
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

//hash one block of data
Hash sha256(std::span<const uint8_t> data);

//convert a hash to lowercase hex
std::string toHex(const Hash& hash);

//parse a 64 character hex hash
std::optional<Hash> hashFromHex(const std::string& text);

} //namespace peyvand::storage
