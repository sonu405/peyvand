#pragma once

#include "PeerID.hpp"
#include <Chunker.hpp>
#include <Sha256.hpp>
#include <StorageService.hpp>

#include <asio/io_context.hpp>
#include <asio/ip/udp.hpp>
#include <asio/post.hpp>

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

class Peer;
class StorageNode;

struct PeerInfo {
    PeerID id;
    asio::ip::udp::endpoint endpoint;
};

struct FileSummary {
    peyvand::storage::FileManifest manifest;
    peyvand::storage::PublishStatus publishStatus = peyvand::storage::PublishStatus::Unknown;
    std::vector<std::vector<PeerID>> holders;
    std::vector<bool> localChunks;
};

struct ChatEntry {
    std::string sender;
    std::string text;
    bool outgoing = false;
};

struct DownloadResult {
    bool ok = false;
    std::string fileName;
    std::filesystem::path outputPath;
    uint32_t lostChunks = 0;
    std::vector<std::string> peerLines;
    std::string error;
};

struct DownloadStartResult {
    bool started = false;
    std::string fileName;
    uint32_t chunkCount = 0;
    std::size_t remotePeerCount = 0;
    std::string error;
};

struct AppSnapshot {
    std::string selfId;
    std::string selfTag;
    uint16_t port = 0;
    bool downloading = false;
    std::string activeDownloadName;
    std::vector<PeerInfo> peers;
    std::vector<FileSummary> files;
    std::size_t localChunkCount = 0;
};

//Thread-safe application facade shared by CLI and TUI frontends.
class PeerApp {
  public:
    using NotifyCallback = std::function<void()>;
    using DownloadCallback = std::function<void(const DownloadResult&)>;

    PeerApp(asio::io_context& context, Peer& peer, StorageNode& storage);
    ~PeerApp();

    PeerApp(const PeerApp&) = delete;
    PeerApp& operator=(const PeerApp&) = delete;

    asio::io_context& context() {
        return context_;
    }

    //Install a ring-buffer spdlog sink (used by TUI so logs do not corrupt the screen).
    void installLogSink();
    void setOnUpdate(NotifyCallback cb);
    void setOnStop(NotifyCallback cb);

    AppSnapshot snapshot();
    std::vector<PeerInfo> peers();
    std::vector<FileSummary> files(std::string_view idPrefix = "");
    std::vector<ChatEntry> chatHistory() const;
    std::vector<std::string> logs() const;
    std::optional<peyvand::storage::PublishStatus> publishStatusOf(std::string_view hexId);

    peyvand::storage::PublishResult publish(const std::filesystem::path& path);
    void publishAsync(const std::filesystem::path& path,
                      std::function<void(const peyvand::storage::PublishResult&)> onDone = {});
    DownloadStartResult startDownload(std::string_view idPrefix,
                                      const std::filesystem::path& outPath,
                                      DownloadCallback onComplete = {});
    bool sendChat(std::string_view message, std::optional<PeerID> target = std::nullopt);
    void tick();
    void shutdown();

  private:
    struct DownloadJob;

    template <typename Fn> auto onIo(Fn&& fn) {
        using R = std::invoke_result_t<Fn>;
        if (ioThreadId_ == std::this_thread::get_id()) return fn();
        if (stopped_.load()) {
            if constexpr (std::is_void_v<R>) return;
            else
                return R{};
        }
        std::promise<R> promise;
        auto future = promise.get_future();
        asio::post(context_, [&promise, f = std::forward<Fn>(fn)]() mutable {
            try {
                if constexpr (std::is_void_v<R>) {
                    f();
                    promise.set_value();
                } else {
                    promise.set_value(f());
                }
            } catch (...) { promise.set_exception(std::current_exception()); }
        });
        return future.get();
    }

    void pushChat(ChatEntry entry);
    void pushLog(std::string line);
    void notifyUi();
    void cancelActiveDownload();
    void finishDownload(const std::shared_ptr<DownloadJob>& job, bool ok,
                        const DownloadCallback& onComplete);
    void postStorage(std::function<void()> fn);

    std::vector<PeerInfo> peersUnsafe() const;
    std::vector<FileSummary> filesUnsafe(std::string_view idPrefix) const;

    asio::io_context& context_;
    Peer& peer_;
    StorageNode& storage_;
    std::thread::id ioThreadId_;
    std::atomic<bool> stopped_{false};
    std::atomic<bool> statusCheckPending_{false};

    std::shared_ptr<DownloadJob> activeDownload_;
    std::shared_ptr<bool> alive_;
    std::size_t lastFileCount_ = 0;  //storage worker thread only
    bool lastHadPublishing_ = false; //storage worker thread only

    mutable std::mutex uiMutex_;
    NotifyCallback onUpdate_;
    NotifyCallback onStop_;
    std::vector<ChatEntry> chat_;
    std::vector<std::string> logs_;
};
