#include "commands.hpp"
#include "PeerApp.hpp"

#include <Sha256.hpp>

#include <asio/as_tuple.hpp>
#include <asio/posix/stream_descriptor.hpp>
#include <asio/read_until.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <unistd.h>

namespace {

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value;
}

const char* statusName(peyvand::storage::PublishStatus status) {
    switch (status) {
    case peyvand::storage::PublishStatus::Unknown:
        return "unknown";
    case peyvand::storage::PublishStatus::InProgress:
        return "in progress";
    case peyvand::storage::PublishStatus::Complete:
        return "complete";
    case peyvand::storage::PublishStatus::Failed:
        return "failed";
    }
    return "unknown";
}

struct CommandEntry {
    std::string_view name;
    std::string_view synopsis;
    std::string_view description;
    bool (*execute)(PeerApp& app, std::istringstream& args);
};

void printHelp(const auto& entries) {
    std::cout << "Commands:\n";
    for (const auto& e : entries) {
        std::cout << "  " << std::left << std::setw(32) << e.synopsis << e.description << '\n';
    }
}

bool cmdHelp(PeerApp&, std::istringstream&);

constexpr std::array<CommandEntry, 10> kCommands = {{
    {"help", "help", "show this help", cmdHelp},
    {"peers", "peers", "show established peers",
     [](PeerApp& app, std::istringstream&) {
         const auto peers = app.peers();
         std::cout << peers.size() << " established peer(s)\n";
         for (const auto& p : peers) {
             std::cout << "  " << p.id.to_string() << " at " << p.endpoint << '\n';
         }
         return true;
     }},
    {"publish", "publish <path>", "publish a file",
     [](PeerApp& app, std::istringstream& args) {
         std::string path;
         std::getline(args >> std::ws, path);
         if (path.empty()) {
             std::cout << "Usage: publish <path>\n";
             return true;
         }
         std::cout << "Hashing and publishing " << path << "...\n";
         app.publishAsync(path, [path](const peyvand::storage::PublishResult& res) {
             if (!res.started) std::cout << "\nPublish failed to start: " << res.error;
             else
                 std::cout << "\nPublishing " << path << " as "
                           << peyvand::storage::toHex(res.fileId);
             std::cout << "\npeyvand> " << std::flush;
         });
         return true;
     }},
    {"files", "files [id-prefix]", "show available shared files",
     [](PeerApp& app, std::istringstream& args) {
         std::string prefix;
         args >> prefix;
         const auto files = app.files(prefix);
         if (files.empty()) {
             std::cout << (prefix.empty() ? "No shared files are available yet.\n"
                                          : "No available file matches that ID prefix.\n");
             return true;
         }
         for (const auto& f : files) {
             std::cout << peyvand::storage::toHex(f.manifest.fileId) << "  " << f.manifest.name
                       << "  " << f.manifest.fileSize << " bytes, " << f.manifest.chunkCount()
                       << " chunks\n";
         }
         return true;
     }},
    {"where", "where <id-prefix>", "show chunk replicas for a file",
     [](PeerApp& app, std::istringstream& args) {
         std::string prefix;
         args >> prefix;
         if (prefix.empty()) {
             std::cout << "Usage: where <file-id-prefix>\n";
             return true;
         }
         const auto files = app.files(prefix);
         if (files.empty()) {
             std::cout << "No available file matches that ID prefix.\n";
             return true;
         }
         for (const auto& f : files) {
             std::cout << peyvand::storage::toHex(f.manifest.fileId) << " (" << f.manifest.name
                       << ")\n";
             for (std::size_t i = 0; i < f.holders.size(); ++i) {
                 std::cout << "  chunk " << i << ":";
                 for (const auto& h : f.holders[i])
                     std::cout << ' ' << h.short_tag();
                 std::cout << '\n';
             }
         }
         return true;
     }},
    {"local", "local", "show locally held chunks",
     [](PeerApp& app, std::istringstream&) {
         bool any = false;
         for (const auto& f : app.files()) {
             const auto id = peyvand::storage::toHex(f.manifest.fileId);
             for (std::size_t i = 0; i < f.localChunks.size(); ++i) {
                 if (f.localChunks[i]) {
                     std::cout << id << " chunk " << i << '\n';
                     any = true;
                 }
             }
         }
         if (!any) std::cout << "No local chunks for available files.\n";
         return true;
     }},
    {"status", "status <file-id>", "show publishing status",
     [](PeerApp& app, std::istringstream& args) {
         std::string prefix;
         args >> prefix;
         if (prefix.empty()) {
             std::cout << "Usage: status <file-id-prefix>\n";
             return true;
         }
         if (prefix.size() == 64) {
             const auto st = app.publishStatusOf(prefix);
             if (!st) std::cout << "File ID must contain 64 hexadecimal characters.\n";
             else if (*st == peyvand::storage::PublishStatus::Unknown)
                 std::cout << "This peer has no publish job for " << prefix << ".\n";
             else
                 std::cout << prefix << ": publishing is " << statusName(*st) << ".\n";
             return true;
         }
         const auto files = app.files(prefix);
         if (files.empty()) std::cout << "No available file matches that ID prefix.\n";
         for (const auto& f : files) {
             std::cout << peyvand::storage::toHex(f.manifest.fileId) << ": publish status is "
                       << statusName(f.publishStatus) << '\n';
         }
         return true;
     }},
    {"download", "download <id-prefix> <outfile>", "download a shared file from peers",
     [](PeerApp& app, std::istringstream& args) {
         std::string prefix, outPath;
         args >> prefix >> outPath;
         if (prefix.empty() || outPath.empty()) {
             std::cout << "Usage: download <file-id-prefix> <output-path>\n";
             return true;
         }
         const auto res = app.startDownload(prefix, outPath, [](const DownloadResult& r) {
             std::cout << "\n--- download finished ---\n";
             for (const auto& line : r.peerLines)
                 std::cout << "  " << line << '\n';
             std::cout << "  lost chunks: " << r.lostChunks << '\n';
             std::cout << (r.ok ? "File written and verified: " + r.outputPath.string() : r.error)
                       << "\npeyvand> " << std::flush;
         });
         if (!res.started) std::cout << res.error << '\n';
         else {
             std::cout << "Downloading " << res.fileName << " (" << res.chunkCount
                       << " chunks) from " << res.remotePeerCount << " remote peer(s)\n";
         }
         return true;
     }},
    {"chat", "chat <message>", "send a message to established peers",
     [](PeerApp& app, std::istringstream& args) {
         std::string msg;
         std::getline(args >> std::ws, msg);
         if (msg.empty()) std::cout << "Usage: chat <message>\n";
         else if (!app.sendChat(msg))
             std::cout << "No established peers to send to.\n";
         return true;
     }},
    {"quit", "quit", "stop the peer",
     [](PeerApp& app, std::istringstream&) {
         app.shutdown();
         return false;
     }},
}};

bool cmdHelp(PeerApp&, std::istringstream&) {
    printHelp(kCommands);
    return true;
}

const CommandEntry* findCommand(std::string_view name) {
    if (name == "exit") name = "quit";
    for (const auto& entry : kCommands) {
        if (entry.name == name) return &entry;
    }
    return nullptr;
}

} //namespace

asio::awaitable<void> commandLoop(PeerApp& app) {
    asio::posix::stream_descriptor input(app.context(), ::dup(STDIN_FILENO));
    asio::streambuf buffer;
    printHelp(kCommands);

    for (;;) {
        std::cout << "peyvand> " << std::flush;
        auto [error, bytesRead] = co_await asio::async_read_until(
            input, buffer, '\n', asio::as_tuple(asio::use_awaitable));
        (void)bytesRead;
        if (error) {
            if (error != asio::error::operation_aborted) {
                spdlog::debug("command input ended: {}", error.message());
            }
            co_return;
        }

        std::istream lineStream(&buffer);
        std::string line;
        std::getline(lineStream, line);

        std::istringstream args(line);
        std::string command;
        args >> command;
        command = lower(std::move(command));

        if (command.empty()) {
            printHelp(kCommands);
            continue;
        }
        const CommandEntry* entry = findCommand(command);
        if (!entry) {
            std::cout << "Unknown command: " << command << " (type help)\n";
            continue;
        }
        if (!entry->execute(app, args)) co_return;
    }
}
