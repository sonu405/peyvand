#include "commands.hpp"

#include <Chunker.hpp>
#include <Placement.hpp>
#include <Sha256.hpp>

#include <asio/as_tuple.hpp>
#include <asio/posix/stream_descriptor.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <iostream>
#include <sstream>
#include <string>
#include <unistd.h>

namespace {

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value;
}

bool startsWith(const std::string& value, const std::string& prefix) {
    return value.size() >= prefix.size() && value.compare(0, prefix.size(), prefix) == 0;
}

std::vector<peyvand::storage::FileManifest> matchingFiles(StorageNode& storage,
                                                          const std::string& prefix) {
    auto files = storage.service().availableFiles();
    files.erase(std::remove_if(files.begin(), files.end(),
                               [&](const auto& file) {
                                   return !startsWith(peyvand::storage::toHex(file.fileId),
                                                      lower(prefix));
                               }),
                files.end());
    return files;
}

void printHelp() {
    std::cout << "Commands:\n"
                 "  help                 show this help\n"
                 "  peers                show established peers\n"
                 "  publish <path>       publish a file\n"
                 "  files                show available shared files\n"
                 "  where <id-prefix>    show chunk replicas for a file\n"
                 "  local                show locally held chunks\n"
                 "  status <file-id>     show publishing status (use full ID while publishing)\n"
                 "  quit                 stop the peer\n";
}

} // namespace

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer, StorageNode& storage) {
    asio::posix::stream_descriptor input(co_await asio::this_coro::executor, ::dup(STDIN_FILENO));
    asio::streambuf buffer;
    printHelp();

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
        std::istringstream commandLine(line);
        std::string command;
        commandLine >> command;
        command = lower(command);

        if (command.empty() || command == "help") {
            printHelp();
        } else if (command == "peers") {
            const auto& established = peer.peerBook.established();
            std::cout << established.size() << " established peer(s)\n";
            for (const auto& [id, session] : established) {
                std::cout << "  " << id.to_string() << " at " << session.endpoint << '\n';
            }
        } else if (command == "publish") {
            std::string path;
            std::getline(commandLine >> std::ws, path);
            if (path.empty()) {
                std::cout << "Usage: publish <path>\n";
                continue;
            }
            const auto result = storage.service().publishFile(path);
            if (!result.started) {
                std::cout << "Publish failed to start: " << result.error << '\n';
            } else {
                std::cout << "Publishing " << path << " as "
                          << peyvand::storage::toHex(result.fileId) << '\n';
            }
        } else if (command == "files") {
            const auto files = storage.service().availableFiles();
            if (files.empty()) std::cout << "No shared files are available yet.\n";
            for (const auto& file : files) {
                std::cout << peyvand::storage::toHex(file.fileId) << "  " << file.name << "  "
                          << file.fileSize << " bytes, " << file.chunkCount() << " chunks\n";
            }
        } else if (command == "where" || command == "status") {
            std::string prefix;
            commandLine >> prefix;
            if (prefix.empty()) {
                std::cout << "Usage: " << command << " <file-id-prefix>\n";
                continue;
            }
            if (command == "status" && prefix.size() == 64) {
                const auto hash = peyvand::storage::hashFromHex(prefix);
                if (!hash) {
                    std::cout << "File ID must contain 64 hexadecimal characters.\n";
                    continue;
                }
                switch (storage.service().publishStatus(*hash)) {
                case peyvand::storage::PublishStatus::Unknown:
                    std::cout << "This peer has no publish job for " << prefix << ".\n";
                    break;
                case peyvand::storage::PublishStatus::InProgress:
                    std::cout << prefix << ": publishing is in progress.\n";
                    break;
                case peyvand::storage::PublishStatus::Complete:
                    std::cout << prefix << ": publishing is complete.\n";
                    break;
                case peyvand::storage::PublishStatus::Failed:
                    std::cout << prefix << ": publishing failed.\n";
                    break;
                }
                continue;
            }
            const auto files = matchingFiles(storage, prefix);
            if (files.empty()) {
                std::cout << "No available file matches that ID prefix.\n";
                continue;
            }
            for (const auto& file : files) {
                const auto id = peyvand::storage::toHex(file.fileId);
                if (command == "status") {
                    const auto status = storage.service().publishStatus(file.fileId);
                    const char* label = "unknown";
                    if (status == peyvand::storage::PublishStatus::InProgress)
                        label = "in progress";
                    if (status == peyvand::storage::PublishStatus::Complete) label = "complete";
                    if (status == peyvand::storage::PublishStatus::Failed) label = "failed";
                    std::cout << id << ": publish status is " << label << '\n';
                } else {
                    std::cout << id << " (" << file.name << ")\n";
                    for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                        std::cout << "  chunk " << index << ":";
                        for (const auto& holder :
                             storage.service().locationsOf(file.fileId, index)) {
                            const auto peerId = StorageNode::toPeerId(holder);
                            std::cout << ' ' << (peerId ? peerId->short_tag() : "<invalid-id>");
                        }
                        std::cout << '\n';
                    }
                }
            }
        } else if (command == "local") {
            bool any = false;
            for (const auto& file : storage.service().availableFiles()) {
                for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                    if (storage.service().readLocalChunk(file.fileId, index)) {
                        std::cout << peyvand::storage::toHex(file.fileId) << " chunk " << index
                                  << '\n';
                        any = true;
                    }
                }
            }
            if (!any) std::cout << "No local chunks for available files.\n";
        } else if (command == "quit" || command == "exit") {
            peer.GoodbyeAll();
            peer.saveKnownPeers();
            context.stop();
            co_return;
        } else {
            std::cout << "Unknown command: " << command << " (type help)\n";
        }
    }
}
