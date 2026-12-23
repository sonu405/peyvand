#include "AgentService.hpp"
#include "AgentTools.hpp"

#include <httplib.h>

#include <cstdlib>
#include <optional>
#include <utility>

namespace peyvand::agent {

namespace {

using json = nlohmann::json;

constexpr const char* kSystemPrompt =
    "You are an assistant embedded inside a Peyvand peer-to-peer node. "
    "Use the provided tools to inspect peers, inspect shared files and chunk holders, "
    "publish files, download files, send chat messages, and read logs. "
    "Never invent peer IDs, file IDs, or results. Keep answers concise.";

struct SplitUrl {
    std::string origin; //scheme://host[:port]
    std::string path;   ///.../chat/completions
};

std::string envString(const char* name) {
    const char* value = std::getenv(name);
    return value ? std::string(value) : std::string{};
}

std::optional<SplitUrl> splitEndpoint(std::string url) {
    while (!url.empty() && url.back() == '/') {
        url.pop_back();
    }
    const auto schemeEnd = url.find("://");
    if (schemeEnd == std::string::npos) return std::nullopt;
    const std::string scheme = url.substr(0, schemeEnd);
    if (scheme != "http" && scheme != "https") return std::nullopt;

    const auto pathStart = url.find('/', schemeEnd + 3);
    std::string origin = pathStart == std::string::npos ? url : url.substr(0, pathStart);
    std::string path = pathStart == std::string::npos ? std::string{} : url.substr(pathStart);

    constexpr const char* kSuffix = "/chat/completions";
    if (!path.ends_with(kSuffix)) { path += kSuffix; }
    return SplitUrl{std::move(origin), std::move(path)};
}

std::string truncate(std::string text, std::size_t maxLen) {
    if (text.size() <= maxLen) return text;
    text.resize(maxLen);
    text += "...";
    return text;
}

json parseToolArgs(const json& fn) {
    if (!fn.is_object() || !fn.contains("arguments")) return json::object();
    const auto& raw = fn.at("arguments");
    if (raw.is_object()) return raw;
    if (raw.is_string()) {
        const std::string text = raw.get<std::string>();
        if (text.empty()) return json::object();
        const json parsed = json::parse(text, nullptr, false);
        if (!parsed.is_discarded() && parsed.is_object()) return parsed;
        return json::object();
    }
    return json::object();
}

} //namespace

AgentConfig AgentConfig::fromEnv() {
    return AgentConfig{
        envString("PEYVAND_AGENT_URL"),
        envString("PEYVAND_AGENT_KEY"),
        envString("PEYVAND_AGENT_MODEL"),
    };
}

bool AgentConfig::isValid() const {
    return !baseUrl.empty() && !model.empty() && splitEndpoint(baseUrl).has_value();
}

AgentService::AgentService(PeerApp& app, AgentConfig config) :
    app_(app), config_(std::move(config)), messages_(json::array()) {
    messages_.push_back({{"role", "system"}, {"content", kSystemPrompt}});
}

AgentService::~AgentService() {
    stop();
}

void AgentService::setOnUpdate(NotifyCallback cb) {
    std::lock_guard<std::mutex> lock(mutex_);
    onUpdate_ = std::move(cb);
}

std::vector<AgentEntry> AgentService::transcript() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return transcript_;
}

void AgentService::notify() {
    NotifyCallback cb;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        cb = onUpdate_;
    }
    if (cb) cb();
}

void AgentService::pushEntry(std::string role, std::string text) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (transcript_.size() >= kMaxTranscript) { transcript_.erase(transcript_.begin()); }
        transcript_.push_back(AgentEntry{std::move(role), std::move(text)});
    }
    notify();
}

void AgentService::trimMessages() {
    if (messages_.size() <= kMaxMessages) return;
    //Keep messages_[0] (system prompt) and drop oldest turns starting on a user boundary
    //so we never leave an orphaned "tool" message without its preceding assistant tool_calls.
    std::size_t cut = messages_.size() - (kMaxMessages - 1);
    while (cut < messages_.size() && messages_[cut].value("role", "") != "user") {
        ++cut;
    }
    if (cut > 1 && cut < messages_.size()) {
        messages_.erase(messages_.begin() + 1,
                        messages_.begin() + static_cast<std::ptrdiff_t>(cut));
    }
}

bool AgentService::ask(const std::string& prompt) {
    if (prompt.empty() || stopping_.load()) return false;
    if (busy_.exchange(true)) return false;

    if (worker_.joinable()) { worker_.join(); }

    if (!config_.isValid()) {
        pushEntry("you", prompt);
        pushEntry("error", "Agent not configured. Set PEYVAND_AGENT_URL (http/https), "
                           "PEYVAND_AGENT_MODEL, and optional PEYVAND_AGENT_KEY.");
        busy_.store(false);
        notify();
        return true;
    }

    pushEntry("you", prompt);
    worker_ = std::thread([this, prompt] { runTurn(prompt); });
    return true;
}

void AgentService::stop() {
    stopping_.store(true);
    if (worker_.joinable()) { worker_.join(); }
    busy_.store(false);
}

void AgentService::runTurn(std::string prompt) {
    struct BusyGuard {
        AgentService& self;
        ~BusyGuard() {
            self.busy_.store(false);
            self.notify();
        }
    } guard{*this};

    const auto endpoint = splitEndpoint(config_.baseUrl);
    if (!endpoint) {
        pushEntry("error", "Invalid PEYVAND_AGENT_URL: " + config_.baseUrl);
        return;
    }

    messages_.push_back({{"role", "user"}, {"content", std::move(prompt)}});
    trimMessages();

    httplib::Client client(endpoint->origin);
    client.set_connection_timeout(10);
    client.set_read_timeout(60);
    client.set_write_timeout(30);

    httplib::Headers headers;
    if (!config_.apiKey.empty()) { headers.emplace("Authorization", "Bearer " + config_.apiKey); }

    const json tools = toolSchemas();

    for (int step = 0; step < kMaxSteps && !stopping_.load(); ++step) {
        const json body = {
            {"model", config_.model},
            {"messages", messages_},
            {"tools", tools},
        };

        auto res = client.Post(endpoint->path, headers, body.dump(), "application/json");
        if (stopping_.load()) return;

        if (!res) {
            pushEntry("error", "HTTP request failed: " + httplib::to_string(res.error()));
            return;
        }
        if (res->status < 200 || res->status >= 300) {
            pushEntry("error",
                      "HTTP " + std::to_string(res->status) + ": " + truncate(res->body, 240));
            return;
        }

        const json parsed = json::parse(res->body, nullptr, false);
        if (parsed.is_discarded() || !parsed.contains("choices") || !parsed["choices"].is_array() ||
            parsed["choices"].empty() || !parsed["choices"][0].contains("message") ||
            !parsed["choices"][0]["message"].is_object()) {
            pushEntry("error", "Unexpected LLM response format.");
            return;
        }

        const json assistantMsg = parsed["choices"][0]["message"];
        if (assistantMsg.contains("tool_calls") && assistantMsg["tool_calls"].is_array() &&
            !assistantMsg["tool_calls"].empty()) {
            messages_.push_back(assistantMsg);
            for (const auto& call : assistantMsg["tool_calls"]) {
                if (stopping_.load()) return;
                if (!call.is_object() || !call.contains("function") ||
                    !call["function"].is_object()) {
                    continue;
                }
                const auto& fn = call["function"];
                const std::string id = call.value("id", "");
                const std::string name = fn.value("name", "");
                const json args = parseToolArgs(fn);

                const json result = executeTool(app_, name, args);
                pushEntry("tool", name + "(" + truncate(args.dump(), 80) + ") -> " +
                                      truncate(result.dump(), 200));

                messages_.push_back({
                    {"role", "tool"},
                    {"tool_call_id", id},
                    {"content", result.dump()},
                });
            }
            continue;
        }

        std::string content;
        if (assistantMsg.contains("content") && assistantMsg["content"].is_string()) {
            content = assistantMsg["content"].get<std::string>();
        }
        messages_.push_back({{"role", "assistant"}, {"content", content}});
        pushEntry("agent", content.empty() ? "(empty reply)" : std::move(content));
        return;
    }

    if (!stopping_.load()) {
        pushEntry("error",
                  "Stopped after " + std::to_string(kMaxSteps) + " tool steps without a reply.");
    }
}

} //namespace peyvand::agent
