#pragma once

#include "Context.hpp"
#include "Fetcher.hpp"

namespace peyvand::storage {

class Rebalancer {
  public:
    Rebalancer(Context& context, Fetcher& fetcher);
    void attach();
    void tick();

  private:
    void rebalance();
    void rebalanceFile(const Hash& fileId);

    Context& ctx_;
    Fetcher& fetcher_;
    Millis lastRun_{0};
};

} // namespace peyvand::storage
