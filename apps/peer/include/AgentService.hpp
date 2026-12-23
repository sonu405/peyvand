#pragma once

#include <nlohmann/json.hpp>

#include <atomic>
#include <cstddef>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

class PeerApp;

namespace peyvand::agent {

struct AgentConfig {
    std::string baseUrl; //PEYVAND_AGENT_URL (e.g. http://127.0.0.1:11434/v1)
    std::string apiKey;  //PEYVAND_AGENT_KEY (optional for local Ollama)
    std::string model;   //PEYVAND_AGENT_MODEL

    static AgentConfig fromEnv();
    bool isValid() const;
};

struct AgentEntry {
    std::string role; //"you", "tool", "agent", "error"
    std::string text;
};

//Runs a bounded OpenAI-compatible tool-calling loop on a background thread.
class AgentService {
  public:
    using NotifyCallback = std::function<void()>;

    static constexpr int kMaxSteps = 5;
    static constexpr std::size_t kMaxTranscript = 200;
    static constexpr std::size_t kMaxMessages = 40;

    AgentService(PeerApp& app, AgentConfig config = AgentConfig::fromEnv());
    ~AgentService();

    AgentService(const AgentService&) = delete;
    AgentService& operator=(const AgentService&) = delete;

    void setOnUpdate(NotifyCallback cb);

    bool configured() const {
        return config_.isValid();
    }
    bool busy() const {
        return busy_.load();
    }
    const std::string& model() const {
        return config_.model;
    }

    std::vector<AgentEntry> transcript() const;

    //Queue one user prompt on the background thread. Returns false if busy or empty.
    bool ask(const std::string& prompt);
    void stop();

  private:
    void runTurn(std::string prompt);
    void pushEntry(std::string role, std::string text);
    void notify();
    void trimMessages();

    PeerApp& app_;
    AgentConfig config_;

    mutable std::mutex mutex_;
    std::vector<AgentEntry> transcript_;
    NotifyCallback onUpdate_;
    nlohmann::json messages_; //accessed only on worker_

    std::atomic<bool> busy_{false};
    std::atomic<bool> stopping_{false};
    std::thread worker_;
};

} //namespace peyvand::agent
