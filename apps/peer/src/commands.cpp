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

void printAsync(asio::io_context& context, std::string output) {
    asio::post(context, [output = std::move(output)] {
        std::cout << '\n' << output << "peyvand> " << std::flush;
    });
}

// Gathers manifest, locations, and local chunks on the storage worker thread, then starts the
// downloader back on the io thread so disk I/O never blocks networking.
void startDownload(asio::io_context& context, Peer& peer, StorageNode& storage,
                   const ActiveDownload& active, const std::string& prefix,
                   const std::string& outPath) {
    if (*active) {
        std::cout << "A download is already running.\n";
        return;
    }

    const PeerID selfId = peer.peerId();
    storage.post([&context, &peer, &storage, active, prefix, outPath, selfId] {
        const auto files = matchingFiles(storage, prefix);
        if (files.size() != 1) {
            printAsync(context, files.empty()
                                    ? "No available file matches that ID prefix.\n"
                                    : "Prefix matches several files, use a longer one.\n");
            return;
        }

        const peyvand::storage::FileManifest manifest = files[0];
        const uint32_t n = manifest.chunkCount();
        auto& svc = storage.service();

        std::vector<std::vector<PeerID>> remoteLocations(n);
        std::map<uint32_t, std::vector<uint8_t>> local;
        for (uint32_t i = 0; i < n; ++i) {
            for (const auto& loc : svc.locationsOf(manifest.fileId, i)) {
                const auto id = StorageNode::toPeerId(loc);
                if (!id) continue;
                if (*id == selfId) {
                    auto data = svc.readLocalChunk(manifest.fileId, i);
                    if (data) local[i] = std::move(*data);
                } else {
                    remoteLocations[i].push_back(*id);
                }
            }
        }

        asio::post(context, [&context, &peer, &storage, active, manifest, outPath, selfId,
                             remoteLocations = std::move(remoteLocations),
                             local = std::move(local)]() mutable {
            if (*active) {
                std::cout << "\nA download is already running.\npeyvand> " << std::flush;
                return;
            }

            auto job = std::make_shared<DownloadJob>();
            job->manifest = std::move(manifest);
            job->out = outPath;
            const uint32_t chunkCount = job->manifest.chunkCount();

            job->peers.push_back(selfId);
            job->holders.assign(chunkCount, {});
            for (uint32_t i = 0; i < chunkCount; ++i) {
                if (local.contains(i)) job->holders[i].push_back(0);
                for (const auto& id : remoteLocations[i]) {
                    if (!peer.peerBook.isEstablished(id)) continue;
                    int idx = 0;
                    auto it = std::find(job->peers.begin(), job->peers.end(), id);
                    if (it == job->peers.end()) {
                        job->peers.push_back(id);
                        idx = static_cast<int>(job->peers.size()) - 1;
                    } else {
                        idx = static_cast<int>(it - job->peers.begin());
                    }
                    job->holders[i].push_back(idx);
                }
            }

            // ChunkQueue never counts a chunk with no holders as lost, so refuse up front.
            std::vector<uint32_t> missing;
            for (uint32_t i = 0; i < chunkCount; ++i)
                if (job->holders[i].empty()) missing.push_back(i);
            if (!missing.empty()) {
                std::cout << "\nCannot download: " << missing.size()
                          << " chunk(s) have no reachable holder (first: " << missing.front()
                          << ").\npeyvand> " << std::flush;
                return;
            }

            job->src = std::make_unique<NetworkChunkSource>(
                context, peer, storage, job->manifest.fileId, job->peers, 0, std::move(local));
            job->dl = std::make_unique<Downloader>(
                chunkCount, job->holders, *job->src, static_cast<int>(job->peers.size()),
                [m = job->manifest](uint32_t i, const std::vector<uint8_t>& d) {
                    return peyvand::storage::verifyChunk(m, i, d);
                },
                kDownloadTimeout);

            *active = job;
            std::cout << "\nDownloading " << job->manifest.name << " (" << chunkCount
                      << " chunks) from " << job->peers.size() - 1
                      << " remote peer(s)\npeyvand> " << std::flush;

            // run() blocks, so it must never run on the io thread: that thread delivers the replies.
            job->th = std::thread([&context, active, job] {
                const bool ok = job->dl->run();
                asio::post(context, [active, job, ok] { finishDownload(active, job, ok); });
            });
        });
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
            std::cout << "Hashing and publishing " << path << "...\n";
            storage.post([&context, &storage, path] {
                const auto result = storage.service().publishFile(path);
                std::ostringstream out;
                if (!result.started) {
                    out << "Publish failed to start: " << result.error << '\n';
                } else {
                    out << "Publishing " << path << " as "
                        << peyvand::storage::toHex(result.fileId) << '\n';
                }
                printAsync(context, out.str());
            });
        } else if (command == "files") {
            storage.post([&context, &storage] {
                const auto files = storage.service().availableFiles();
                std::ostringstream out;
                if (files.empty()) out << "No shared files are available yet.\n";
                for (const auto& file : files) {
                    out << peyvand::storage::toHex(file.fileId) << "  " << file.name << "  "
                        << file.fileSize << " bytes, " << file.chunkCount() << " chunks\n";
                }
                printAsync(context, out.str());
            });
        } else if (command == "where" || command == "status") {
            std::string prefix;
            commandLine >> prefix;
            if (prefix.empty()) {
                std::cout << "Usage: " << command << " <file-id-prefix>\n";
                continue;
            }
            storage.post([&context, &storage, command, prefix] {
                std::ostringstream out;
                if (command == "status" && prefix.size() == 64) {
                    const auto hash = peyvand::storage::hashFromHex(prefix);
                    if (!hash) {
                        out << "File ID must contain 64 hexadecimal characters.\n";
                    } else {
                        const auto status = storage.service().publishStatus(*hash);
                        if (status == peyvand::storage::PublishStatus::Unknown) {
                            out << "This peer has no publish job for " << prefix << ".\n";
                        } else {
                            out << prefix << ": publishing is " << publishStatusName(status)
                                << ".\n";
                        }
                    }
                    printAsync(context, out.str());
                    return;
                }
                const auto files = matchingFiles(storage, prefix);
                if (files.empty()) {
                    out << "No available file matches that ID prefix.\n";
                    printAsync(context, out.str());
                    return;
                }
                for (const auto& file : files) {
                    const auto id = peyvand::storage::toHex(file.fileId);
                    if (command == "status") {
                        out << id << ": publish status is "
                            << publishStatusName(storage.service().publishStatus(file.fileId))
                            << '\n';
                    } else {
                        out << id << " (" << file.name << ")\n";
                        for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                            out << "  chunk " << index << ":";
                            for (const auto& holder :
                                 storage.service().locationsOf(file.fileId, index)) {
                                const auto peerId = StorageNode::toPeerId(holder);
                                out << ' ' << (peerId ? peerId->short_tag() : "<invalid-id>");
                            }
                            out << '\n';
                        }
                    }
                }
                printAsync(context, out.str());
            });
        } else if (command == "local") {
            storage.post([&context, &storage] {
                std::ostringstream out;
                bool any = false;
                for (const auto& file : storage.service().availableFiles()) {
                    for (uint32_t index = 0; index < file.chunkCount(); ++index) {
                        if (storage.service().readLocalChunk(file.fileId, index)) {
                            out << peyvand::storage::toHex(file.fileId) << " chunk " << index
                                << '\n';
                            any = true;
                        }
                    }
                }
                if (!any) out << "No local chunks for available files.\n";
                printAsync(context, out.str());
            });
        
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
