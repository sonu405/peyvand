#pragma once

#include <asio/awaitable.hpp>

class PeerApp;

asio::awaitable<void> commandLoop(PeerApp& app);
