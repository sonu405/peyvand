#pragma once

#include "Peer.hpp"
#include "StorageNode.hpp"

#include <asio/awaitable.hpp>
#include <asio/io_context.hpp>

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer, StorageNode& storage);
