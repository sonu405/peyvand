#pragma once

#include <functional>
#include <map>
#include <utility>
#include <vector>

namespace peyvand::storage {

template <class Key, class... Args> class HandlerTable {
  public:
    using Handler = std::function<void(Args...)>;

    void on(Key key, Handler handler) {
        handlers_[key].push_back(std::move(handler));
    }

    void dispatch(Key key, Args... args) const {
        const auto it = handlers_.find(key);
        if (it == handlers_.end()) { return; }
        for (const Handler& handler : it->second) {
            handler(args...);
        }
    }

  private:
    std::map<Key, std::vector<Handler>> handlers_;
};

} // namespace peyvand::storage
