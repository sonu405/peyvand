#pragma once

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>

class Peer;
namespace peyvand::storage {
class Storage;
}

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer,
                                  peyvand::storage::Storage& storage);
