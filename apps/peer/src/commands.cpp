#include "commands.hpp"
#include "Peer.hpp"
#include <Storage.hpp>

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
#include <string_view>
#include <unistd.h>
#include <vector>

namespace {

std::string lower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value;
}

std::vector<peyvand::storage::FileManifest> matchingFiles(peyvand::storage::Storage& storage,
                                                          std::string_view prefix) {
    const std::string normalizedPrefix = lower(std::string(prefix));
    auto files = storage.availableFiles();
    files.erase(std::remove_if(
                    files.begin(), files.end(),
                    [&](const auto& file) {
                        return !peyvand::storage::toHex(file.fileId).starts_with(normalizedPrefix);
                    }),
                files.end());
    return files;
}

const char* publishStatusName(peyvand::storage::PublishStatus status) {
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

const char* downloadStatusName(peyvand::storage::DownloadStatus status) {
    switch (status) {
    case peyvand::storage::DownloadStatus::Unknown:
        return "unknown";
    case peyvand::storage::DownloadStatus::InProgress:
        return "in progress";
    case peyvand::storage::DownloadStatus::Complete:
        return "complete";
    case peyvand::storage::DownloadStatus::Failed:
        return "failed";
    }
    return "unknown";
}

void printHelp() {
    std::cout << "Commands:\n"
                 "  help                 show this help\n"
                 "  peers                show established peers\n"
                 "  publish <path>       publish a file\n"
                 "  download <id> <path> download a file to a path\n"
                 "  files                show available shared files\n"
                 "  where <id-prefix>    show chunk replicas for a file\n"
                 "  local                show locally held chunks\n"
                 "  status <file-id>     show publishing status (use full ID while publishing)\n"
                 "  quit                 stop the peer\n";
}

} // namespace

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer,
                                  peyvand::storage::Storage& storage) {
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
            const auto result = storage.publishFile(path);
            if (!result.started) {
                std::cout << "Publish failed to start: " << result.error << '\n';
            } else {
                std::cout << "Publishing " << path << " as "
                          << peyvand::storage::toHex(result.fileId) << '\n';
            }
        } else if (command == "files") {
            const auto files = storage.availableFiles();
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
                const auto publishStatus = storage.publishStatus(*hash);
                if (publishStatus != peyvand::storage::PublishStatus::Unknown) {
                    std::cout << prefix << ": publishing is " << publishStatusName(publishStatus)
                              << ".\n";
                } else if (storage.downloadStatus(*hash) !=
                           peyvand::storage::DownloadStatus::Unknown) {
                    std::cout << prefix << ": downloading is "
                              << downloadStatusName(storage.downloadStatus(*hash)) << ".\n";
                } else {
                    std::cout << "This peer has no publish job for " << prefix << ".\n";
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
                    std::cout << id << ": publish status is "
                              << publishStatusName(storage.publishStatus(file.fileId)) << '\n';
                } else {
                    std::cout << id << " (" << file.name << ")\n";
                    for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                        std::cout << "  chunk " << index << ":";
                        for (const auto& holder : storage.locationsOf(file.fileId, index)) {
                            std::cout << ' ' << holder.short_tag();
                        }
                        std::cout << '\n';
                    }
                }
            }
        } else if (command == "local") {
            bool any = false;
            for (const auto& file : storage.availableFiles()) {
                for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                    if (storage.readLocalChunk(file.fileId, index)) {
                        std::cout << peyvand::storage::toHex(file.fileId) << " chunk " << index
                                  << '\n';
                        any = true;
                    }
                }
            }
            if (!any) std::cout << "No local chunks for available files.\n";
        } else if (command == "download") {
            std::string prefix;
            std::string output;
            commandLine >> prefix >> std::ws;
            std::getline(commandLine, output);
            if (prefix.empty() || output.empty()) {
                std::cout << "Usage: download <file-id-or-prefix> <output-path>\n";
                continue;
            }
            const auto files = matchingFiles(storage, prefix);
            if (files.size() != 1) {
                std::cout << (files.empty() ? "No available file matches that ID.\n"
                                            : "ID prefix matches more than one file.\n");
                continue;
            }
            if (!storage.download(files.front().fileId, output)) {
                std::cout << "Download could not start. Check the file ID, output path, and "
                             "whether a download is already active.\n";
            } else {
                std::cout << "Downloading " << files.front().name << " to " << output << ".\n";
            }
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
