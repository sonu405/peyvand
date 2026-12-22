#include "AgentTools.hpp"
#include "PeerApp.hpp"

#include <Sha256.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <optional>
#include <string>
#include <vector>

namespace peyvand::agent {

namespace {

using json = nlohmann::json;

std::string toLower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value;
}

const char* publishStatusName(peyvand::storage::PublishStatus status) {
    switch (status) {
    case peyvand::storage::PublishStatus::Unknown:
        return "synced";
    case peyvand::storage::PublishStatus::InProgress:
        return "in_progress";
    case peyvand::storage::PublishStatus::Complete:
        return "complete";
    case peyvand::storage::PublishStatus::Failed:
        return "failed";
    }
    return "unknown";
}

std::optional<std::string> optionalString(const json& args, const char* key) {
    if (!args.is_object() || !args.contains(key)) return std::nullopt;
    const auto& value = args.at(key);
    if (!value.is_string()) return std::nullopt;
    return value.get<std::string>();
}

json makeToolSchema(const char* name, const char* description, json parameters) {
    return json{
        {"type", "function"},
        {"function",
         {
             {"name", name},
             {"description", description},
             {"parameters", std::move(parameters)},
         }},
    };
}

json runListPeers(PeerApp& app) {
    const auto peers = app.peers();
    json list = json::array();
    for (const auto& p : peers) {
        list.push_back({
            {"id", p.id.to_string()},
            {"short_tag", p.id.short_tag()},
            {"endpoint",
             p.endpoint.address().to_string() + ":" + std::to_string(p.endpoint.port())},
        });
    }
    return {{"count", peers.size()}, {"peers", std::move(list)}};
}

json runListFiles(PeerApp& app, const json& args) {
    const std::string prefix = optionalString(args, "id_prefix").value_or("");
    const auto files = app.files(prefix);
    json list = json::array();

    for (const auto& f : files) {
        json local = json::array();
        for (std::size_t i = 0; i < f.localChunks.size(); ++i) {
            if (f.localChunks[i]) local.push_back(i);
        }

        json holders = json::object();
        for (std::size_t i = 0; i < f.holders.size(); ++i) {
            json tags = json::array();
            for (const auto& id : f.holders[i]) {
                tags.push_back(id.short_tag());
            }
            holders[std::to_string(i)] = std::move(tags);
        }

        list.push_back({
            {"file_id", peyvand::storage::toHex(f.manifest.fileId)},
            {"name", f.manifest.name},
            {"size", f.manifest.fileSize},
            {"chunk_count", f.manifest.chunkCount()},
            {"publish_status", publishStatusName(f.publishStatus)},
            {"local_chunks", std::move(local)},
            {"holders", std::move(holders)},
        });
    }
    return {{"count", files.size()}, {"files", std::move(list)}};
}

json runPublishFile(PeerApp& app, const json& args) {
    const auto path = optionalString(args, "path");
    if (!path || path->empty()) {
        return {{"started", false}, {"error", "missing required string argument: path"}};
    }
    const auto res = app.publish(*path);
    if (!res.started) { return {{"started", false}, {"error", res.error}}; }
    return {{"started", true}, {"file_id", peyvand::storage::toHex(res.fileId)}};
}

json runDownloadFile(PeerApp& app, const json& args) {
    const auto prefix = optionalString(args, "id_prefix");
    const auto outPath = optionalString(args, "output_path");
    if (!prefix || prefix->empty() || !outPath || outPath->empty()) {
        return {{"started", false},
                {"error", "missing required string arguments: id_prefix, output_path"}};
    }
    const auto res = app.startDownload(*prefix, *outPath, [](const DownloadResult& done) {
        if (done.ok) {
            spdlog::info("agent download finished: {} -> {}", done.fileName,
                         done.outputPath.string());
        } else {
            spdlog::warn("agent download failed: {} ({})", done.fileName, done.error);
        }
    });
    if (!res.started) { return {{"started", false}, {"error", res.error}}; }
    return {
        {"started", true},
        {"file_name", res.fileName},
        {"chunk_count", res.chunkCount},
        {"remote_peers", res.remotePeerCount},
    };
}

json runSendChat(PeerApp& app, const json& args) {
    const auto message = optionalString(args, "message");
    if (!message || message->empty()) {
        return {{"sent", false}, {"error", "missing required string argument: message"}};
    }

    std::optional<PeerID> target;
    std::string targetLabel = "all";
    if (const auto tag = optionalString(args, "target_tag"); tag && !tag->empty()) {
        const std::string needle = toLower(*tag);
        for (const auto& p : app.peers()) {
            if (toLower(p.id.short_tag()) == needle || toLower(p.id.to_string()) == needle) {
                target = p.id;
                targetLabel = p.id.short_tag();
                break;
            }
        }
        if (!target) {
            return {{"sent", false}, {"error", "no established peer matches: " + *tag}};
        }
    }

    if (!app.sendChat(*message, target)) {
        return {{"sent", false}, {"error", "no reachable peer to send chat message"}};
    }
    return {{"sent", true}, {"target", targetLabel}};
}

json runGetLogs(PeerApp& app, const json& args) {
    int limit = 20;
    if (args.is_object() && args.contains("limit") && args.at("limit").is_number_integer()) {
        limit = std::clamp(args.at("limit").get<int>(), 1, 100);
    }

    const auto logs = app.logs();
    const std::size_t count = static_cast<std::size_t>(limit);
    const std::size_t start = logs.size() > count ? logs.size() - count : 0;

    json out = json::array();
    for (std::size_t i = start; i < logs.size(); ++i) {
        out.push_back(logs[i]);
    }
    return {{"count", out.size()}, {"logs", std::move(out)}};
}

} //namespace

nlohmann::json toolSchemas() {
    return json::array({
        makeToolSchema("list_peers",
                       "List all currently connected (established) peers with ID, short_tag, and "
                       "UDP endpoint.",
                       {{"type", "object"}, {"properties", json::object()}}),
        makeToolSchema("list_files",
                       "List available shared files, chunk counts, publish status, local chunks, "
                       "and chunk holder short tags.",
                       {{"type", "object"},
                        {"properties",
                         {{"id_prefix",
                           {{"type", "string"},
                            {"description", "Optional hex file ID prefix to filter results."}}}}}}),
        makeToolSchema(
            "publish_file", "Publish a local file into the distributed peer storage network.",
            {{"type", "object"},
             {"properties",
              {{"path",
                {{"type", "string"}, {"description", "Path to the local file to publish."}}}}},
             {"required", json::array({"path"})}}),
        makeToolSchema(
            "download_file",
            "Start downloading an available shared file from peers to a local path.",
            {{"type", "object"},
             {"properties",
              {{"id_prefix",
                {{"type", "string"}, {"description", "Full hex file ID or unique prefix."}}},
               {"output_path",
                {{"type", "string"}, {"description", "Local output file path to write."}}}}},
             {"required", json::array({"id_prefix", "output_path"})}}),
        makeToolSchema(
            "send_chat", "Send a chat message to all established peers or one specific peer.",
            {{"type", "object"},
             {"properties",
              {{"message", {{"type", "string"}, {"description", "Chat message text to send."}}},
               {"target_tag",
                {{"type", "string"},
                 {"description",
                  "Optional 4-char peer short_tag or full ID. Omit to broadcast."}}}}},
             {"required", json::array({"message"})}}),
        makeToolSchema("get_logs", "Read the most recent log lines from this peer.",
                       {{"type", "object"},
                        {"properties",
                         {{"limit",
                           {{"type", "integer"},
                            {"description", "Maximum number of lines (1-100, default 20)."}}}}}}),
    });
}

nlohmann::json executeTool(PeerApp& app, const std::string& name, const nlohmann::json& args) {
    if (name == "list_peers") return runListPeers(app);
    if (name == "list_files") return runListFiles(app, args);
    if (name == "publish_file") return runPublishFile(app, args);
    if (name == "download_file") return runDownloadFile(app, args);
    if (name == "send_chat") return runSendChat(app, args);
    if (name == "get_logs") return runGetLogs(app, args);
    return {{"error", "unknown tool: " + name}};
}

} //namespace peyvand::agent
