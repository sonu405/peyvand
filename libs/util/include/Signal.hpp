#pragma once

#include "asio.hpp"
#include <functional>
#include <memory>
#include <optional>
#include <spdlog/spdlog.h>
#include <utility>
#include <vector>

template <class... Args> class Signal {
  public:
    using Slot = std::function<void(const Args&...)>;

    Signal() : slots_(std::make_shared<std::vector<Slot>>()) {}
    explicit Signal(asio::any_io_executor ex) :
        ex_(std::move(ex)), slots_(std::make_shared<std::vector<Slot>>()) {}

    void connect(Slot slot) {
        if (!ex_) {
            slots_->push_back(std::move(slot));
            return;
        }
        asio::post(*ex_, [s = slots_, slot = std::move(slot)]() mutable {
            s->push_back(std::move(slot)); // serialized with emits on ex_
        });
    }

    void emit(Args... args) {
        if (!ex_) {
            auto snapshot = *slots_;
            for (const auto& slot : snapshot) {
                slot(args...);
            }
            return;
        }
        asio::post(*ex_, [s = slots_, ... args = std::move(args)] {
            auto snapshot = *s; // safe if a slot calls connect()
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
    std::optional<asio::any_io_executor> ex_;
    std::shared_ptr<std::vector<Slot>> slots_;
};
