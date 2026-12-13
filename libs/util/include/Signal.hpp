#pragma once

#include "asio.hpp"
#include <vector>

template <class... Args> class Signal {
  public:
    using Slot = std::function<void(const Args&...)>;

    explicit Signal(asio::any_io_executor ex) :
        ex_(std::move(ex)), slots_(std::make_shared<std::vector<Slot>>()) {}

    void connect(Slot slot) {
        asio::post(ex_, [s = slots_, slot = std::move(slot)]() mutable {
            s->push_back(std::move(slot)); //serialized with emits on ex_
        });
    }

    void emit(Args... args) {
        asio::post(ex_, [s = slots_, ... args = std::move(args)] {
            auto snapshot = *s; //safe if a slot calls connect()
            for (const auto& slot : snapshot) {
                try {
                    slot(args...);
                } catch (const std::exception& e) {
                    spdlog::error("listener failed: {}", e.what());
                } catch (...) { spdlog::error("listener failed with an unknown exception"); }
            }
        });
    }

  private:
    asio::any_io_executor ex_;
    std::shared_ptr<std::vector<Slot>> slots_;
};