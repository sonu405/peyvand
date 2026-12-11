#include "commands.hpp"
#include "Peer.hpp"
#include "StorageNode.hpp"

#include "Downloader.hpp"
#include "NetworkChunkSource.hpp"

#include <Chunker.hpp>
#include <asio/post.hpp>

#include <chrono>
#include <filesystem>
#include <map>
#include <memory>
#include <thread>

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

std::vector<peyvand::storage::FileManifest> matchingFiles(StorageNode& storage,
                                                          std::string_view prefix) {
    const std::string normalizedPrefix = lower(std::string(prefix));
    auto files = storage.service().availableFiles();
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

// A 64 KB chunk is ~60 reliable frames, so allow generous time per chunk.
constexpr auto kDownloadTimeout = std::chrono::milliseconds(3000);

struct DownloadJob {
    peyvand::storage::FileManifest manifest;
    std::filesystem::path out;
    std::vector<PeerID> peers;             // index 0 = this peer
    std::vector<std::vector<int>> holders; // ChunkQueue keeps a reference, so declare before dl
    std::unique_ptr<NetworkChunkSource> src;
    std::unique_ptr<Downloader> dl;
    std::thread th;
};
using ActiveDownload = std::shared_ptr<std::shared_ptr<DownloadJob>>;

// Runs on the io thread once Downloader::run() has returned.
void finishDownload(const ActiveDownload& active, const std::shared_ptr<DownloadJob>& job,
                    bool ok) {
    job->th.join();
    job->src->detach();
    active->reset();

    std::cout << "\n--- download finished ---\n";
    for (size_t p = 0; p < job->peers.size(); ++p) {
        std::cout << "  " << (p == 0 ? std::string("local") : job->peers[p].short_tag())
                  << ": served " << job->dl->served_by(static_cast<int>(p)) << ", rejected "
                  << job->dl->rejected_by(static_cast<int>(p)) << '\n';
    }
    std::cout << "  lost chunks: " << job->dl->lost_chunks() << '\n';

    if (!ok) {
        std::cout << "Download incomplete, no file written.\n";
    } else {
        try {
            peyvand::storage::assembleFile(
                job->manifest, [&](uint32_t i) { return job->dl->chunk(i); }, job->out);
            std::cout << "File written and verified: " << job->out.string() << '\n';
        } catch (const std::exception& e) {
            std::cout << "Assembly failed: " << e.what() << '\n';
        }
    }
    std::cout << "peyvand> " << std::flush;
}

// Runs on the io thread: gathers everything from SQLite/StorageService, then starts a worker thread.
void startDownload(asio::io_context& context, Peer& peer, StorageNode& storage,
                   const ActiveDownload& active, const std::string& prefix,
                   const std::string& outPath) {
    if (*active) {
        std::cout << "A download is already running.\n";
        return;
    }
    const auto files = matchingFiles(storage, prefix);
    if (files.size() != 1) {
        std::cout << (files.empty() ? "No available file matches that ID prefix.\n"
                                    : "Prefix matches several files, use a longer one.\n");
        return;
    }

    auto job = std::make_shared<DownloadJob>();
    job->manifest = files[0];
    job->out = outPath;
    const uint32_t n = job->manifest.chunkCount();
    auto& svc = storage.service();

    job->peers.push_back(peer.peerId());
    job->holders.assign(n, {});
    std::map<uint32_t, std::vector<uint8_t>> local;

    for (uint32_t i = 0; i < n; ++i) {
        for (const auto& loc : svc.locationsOf(job->manifest.fileId, i)) {
            const auto id = StorageNode::toPeerId(loc);
            if (!id) continue;
            int idx = 0;
            if (*id == peer.peerId()) {
                auto data = svc.readLocalChunk(job->manifest.fileId, i);
                if (!data) continue; // claimed but unreadable: do not count self as a holder
                local[i] = std::move(*data);
            } else {
                if (!peer.peerBook.isEstablished(*id)) continue;
                auto it = std::find(job->peers.begin(), job->peers.end(), *id);
                if (it == job->peers.end()) {
                    job->peers.push_back(*id);
                    idx = static_cast<int>(job->peers.size()) - 1;
                } else {
                    idx = static_cast<int>(it - job->peers.begin());
                }
            }
            job->holders[i].push_back(idx);
        }
    }

    // ChunkQueue never counts a chunk with no holders as lost, so refuse up front.
    std::vector<uint32_t> missing;
    for (uint32_t i = 0; i < n; ++i)
        if (job->holders[i].empty()) missing.push_back(i);
    if (!missing.empty()) {
        std::cout << "Cannot download: " << missing.size()
                  << " chunk(s) have no reachable holder (first: " << missing.front() << ").\n";
        return;
    }

    job->src = std::make_unique<NetworkChunkSource>(context, peer, storage, job->manifest.fileId,
                                                    job->peers, 0, std::move(local));
    job->dl = std::make_unique<Downloader>(
        n, job->holders, *job->src, static_cast<int>(job->peers.size()),
        [m = job->manifest](uint32_t i, const std::vector<uint8_t>& d) {
            return peyvand::storage::verifyChunk(m, i, d);
        },
        kDownloadTimeout);

    *active = job;
    std::cout << "Downloading " << job->manifest.name << " (" << n << " chunks) from "
              << job->peers.size() - 1 << " remote peer(s)\n";

    // run() blocks, so it must never run on the io thread: that thread delivers the replies.
    job->th = std::thread([&context, active, job] {
        const bool ok = job->dl->run();
        asio::post(context, [active, job, ok] { finishDownload(active, job, ok); });
    });
}
// addition end


void printHelp() {
    std::cout << "Commands:\n"
                 "  help                 show this help\n"
                 "  peers                show established peers\n"
                 "  publish <path>       publish a file\n"
                 "  files                show available shared files\n"
                 "  where <id-prefix>    show chunk replicas for a file\n"
                 "  local                show locally held chunks\n"
                 "  status <file-id>     show publishing status (use full ID while publishing)\n"
                 "  download <id-prefix> <outfile>   download a shared file from several peers\n"
                 "  quit                 stop the peer\n";
}

} //namespace

asio::awaitable<void> commandLoop(asio::io_context& context, Peer& peer, StorageNode& storage) {
    asio::posix::stream_descriptor input(co_await asio::this_coro::executor, ::dup(STDIN_FILENO));
    asio::streambuf buffer;
    printHelp();

    
    auto active = std::make_shared<std::shared_ptr<DownloadJob>>();
    peer.addPeerDownListener([active](const PeerID& id) {
        if (auto job = *active) {
            job->dl->peerLeft(job->src->indexOf(id)); // mark dead first so no new request is made to it
            job->src->peerLeft(id); // then wake workers already waiting on it
        }
    });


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
                const auto status = storage.service().publishStatus(*hash);
                if (status == peyvand::storage::PublishStatus::Unknown) {
                    std::cout << "This peer has no publish job for " << prefix << ".\n";
                } else {
                    std::cout << prefix << ": publishing is " << publishStatusName(status) << ".\n";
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
                              << publishStatusName(storage.service().publishStatus(file.fileId))
                              << '\n';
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
        
        //download command 
        } else if (command == "download") {
            std::string prefix, outPath;
            commandLine >> prefix >> outPath;
            if (prefix.empty() || outPath.empty()) {
                std::cout << "Usage: download <file-id-prefix> <output-path>\n";
                continue;
            }
            startDownload(context, peer, storage, active, prefix, outPath);
        } //downlaod command end
        else if (command == "quit" || command == "exit") {
            peer.GoodbyeAll();
            peer.saveKnownPeers();
            context.stop();
            co_return;
        } else {
            std::cout << "Unknown command: " << command << " (type help)\n";
        }
    }
}
