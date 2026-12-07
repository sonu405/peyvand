#pragma once

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>

class Peer;
class StorageNode;

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer, StorageNode& storage);
