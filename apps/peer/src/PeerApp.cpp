#include "PeerApp.hpp"

#include "ChannelMux.hpp"
#include "Downloader.hpp"
#include "NetworkChunkSource.hpp"
#include "Peer.hpp"
#include "StorageNode.hpp"

#include <spdlog/sinks/base_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <exception>
#include <map>
#include <utility>

namespace {

constexpr auto kDownloadTimeout = std::chrono::milliseconds(3000);
constexpr std::size_t kMaxHistory = 200;

std::string toLower(std::string value) {
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return value;
}

class AppLogSink final : public spdlog::sinks::base_sink<std::mutex> {
  public:
    explicit AppLogSink(std::function<void(std::string)> push) : push_(std::move(push)) {}

  protected:
    void sink_it_(const spdlog::details::log_msg& msg) override {
        spdlog::memory_buf_t formatted;
        formatter_->format(msg, formatted);
        std::string text = fmt::to_string(formatted);
        while (!text.empty() && (text.back() == '\n' || text.back() == '\r'))
            text.pop_back();
        if (push_) push_(std::move(text));
    }
    void flush_() override {}

  private:
    std::function<void(std::string)> push_;
};

template <typename Fn>
auto callOnStorage(StorageNode& storage, std::atomic<bool>& stopped, Fn&& fn) {
    using R = std::invoke_result_t<Fn>;
    if (stopped.load()) {
        if constexpr (std::is_void_v<R>) return;
        else
            return R{};
    }
    std::promise<R> promise;
    auto future = promise.get_future();
    storage.post([&promise, f = std::forward<Fn>(fn)]() mutable {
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

} //namespace

struct PeerApp::DownloadJob {
    peyvand::storage::FileManifest manifest;
    std::filesystem::path out;
    std::vector<PeerID> peers;             //index 0 = this peer
    std::vector<std::vector<int>> holders; //ChunkQueue keeps a reference, so declare before dl
    std::unique_ptr<NetworkChunkSource> src;
    std::unique_ptr<Downloader> dl;
    std::thread thread;
};

PeerApp::PeerApp(asio::io_context& context, Peer& peer, StorageNode& storage) :
    context_(context),
    peer_(peer),
    storage_(storage),
    ioThreadId_(std::this_thread::get_id()),
    alive_(std::make_shared<bool>(true)) {
    asio::post(context_, [this] { ioThreadId_ = std::this_thread::get_id(); });

    std::weak_ptr<bool> aliveWeak = alive_;
    peer_.addPeerUpListener([this, aliveWeak](const PeerID&) {
        if (!aliveWeak.expired()) notifyUi();
    });
    peer_.addPeerDownListener([this, aliveWeak](const PeerID& id) {
        if (aliveWeak.expired()) return;
        if (activeDownload_) {
            activeDownload_->dl->peerLeft(activeDownload_->src->indexOf(id));
            activeDownload_->src->peerLeft(id);
        }
        notifyUi();
    });
    peer_.onChannel(ChannelMux::kChat, [this, aliveWeak](const PeerID& from, std::string msg) {
        if (aliveWeak.expired()) return;
        spdlog::info("chat from {}: {}", from.short_tag(), msg);
        pushChat(ChatEntry{from.short_tag(), std::move(msg), false});
    });
}

PeerApp::~PeerApp() {
    *alive_ = false;
    cancelActiveDownload();
}

void PeerApp::installLogSink() {
    std::weak_ptr<bool> aliveWeak = alive_;
    auto sink = std::make_shared<AppLogSink>([this, aliveWeak](std::string line) {
        if (!aliveWeak.expired()) pushLog(std::move(line));
    });
    sink->set_pattern("[%H:%M:%S] [%l] %v");
    auto logger = spdlog::default_logger();
    logger->sinks().clear();
    logger->sinks().push_back(std::move(sink));
}

void PeerApp::setOnUpdate(NotifyCallback cb) {
    std::lock_guard<std::mutex> lock(uiMutex_);
    onUpdate_ = std::move(cb);
}

void PeerApp::setOnStop(NotifyCallback cb) {
    std::lock_guard<std::mutex> lock(uiMutex_);
    onStop_ = std::move(cb);
}

void PeerApp::notifyUi() {
    if (stopped_.load()) return;
    NotifyCallback cb;
    {
        std::lock_guard<std::mutex> lock(uiMutex_);
        cb = onUpdate_;
    }
    if (cb) cb();
}

void PeerApp::pushChat(ChatEntry entry) {
    {
        std::lock_guard<std::mutex> lock(uiMutex_);
        if (chat_.size() >= kMaxHistory) chat_.erase(chat_.begin());
        chat_.push_back(std::move(entry));
    }
    notifyUi();
}

void PeerApp::pushLog(std::string line) {
    {
        std::lock_guard<std::mutex> lock(uiMutex_);
        if (logs_.size() >= kMaxHistory) logs_.erase(logs_.begin());
        logs_.push_back(std::move(line));
    }
    notifyUi();
}

std::vector<ChatEntry> PeerApp::chatHistory() const {
    std::lock_guard<std::mutex> lock(uiMutex_);
    return chat_;
}

std::vector<std::string> PeerApp::logs() const {
    std::lock_guard<std::mutex> lock(uiMutex_);
    return logs_;
}

std::vector<PeerInfo> PeerApp::peersUnsafe() const {
    const auto& established = peer_.peerBook.established();
    std::vector<PeerInfo> out;
    out.reserve(established.size());
    for (const auto& [id, session] : established) {
        out.push_back(PeerInfo{id, session.endpoint});
    }
    return out;
}

std::vector<FileSummary> PeerApp::filesUnsafe(std::string_view idPrefix) const {
    const std::string normalized = toLower(std::string(idPrefix));
    auto& svc = storage_.service();

    std::vector<FileSummary> out;
    for (const auto& file : svc.availableFiles()) {
        if (!normalized.empty() && !peyvand::storage::toHex(file.fileId).starts_with(normalized)) {
            continue;
        }
        FileSummary summary;
        summary.publishStatus = svc.publishStatus(file.fileId);
        summary.holders.resize(file.chunkCount());
        summary.localChunks.resize(file.chunkCount(), false);

        for (uint32_t i = 0; i < file.chunkCount(); ++i) {
            for (const auto& loc : svc.locationsOf(file.fileId, i)) {
                if (const auto id = StorageNode::toPeerId(loc)) {
                    summary.holders[i].push_back(*id);
                    if (*id == peer_.peerId()) summary.localChunks[i] = true;
                }
            }
        }
        summary.manifest = file;
        out.push_back(std::move(summary));
    }
    return out;
}

void PeerApp::postStorage(std::function<void()> fn) {
    if (stopped_.load()) return;
    storage_.post(std::move(fn));
}

AppSnapshot PeerApp::snapshot() {
    AppSnapshot snap = onIo([this] {
        AppSnapshot s;
        s.selfId = peer_.peerId().to_string();
        s.selfTag = peer_.peerId().short_tag();
        s.port = peer_.port();
        s.downloading = activeDownload_ != nullptr;
        if (activeDownload_) s.activeDownloadName = activeDownload_->manifest.name;
        s.peers = peersUnsafe();
        return s;
    });
    snap.files = callOnStorage(storage_, stopped_, [this] { return filesUnsafe(""); });
    for (const auto& f : snap.files) {
        snap.localChunkCount +=
            static_cast<std::size_t>(std::count(f.localChunks.begin(), f.localChunks.end(), true));
    }
    return snap;
}

std::vector<PeerInfo> PeerApp::peers() {
    return onIo([this] { return peersUnsafe(); });
}

std::vector<FileSummary> PeerApp::files(std::string_view idPrefix) {
    return callOnStorage(storage_, stopped_,
                         [this, prefix = std::string(idPrefix)] { return filesUnsafe(prefix); });
}

std::optional<peyvand::storage::PublishStatus> PeerApp::publishStatusOf(std::string_view hexId) {
    return callOnStorage(
        storage_, stopped_,
        [this, id = std::string(hexId)]() -> std::optional<peyvand::storage::PublishStatus> {
            const auto hash = peyvand::storage::hashFromHex(id);
            if (!hash) return std::nullopt;
            return storage_.service().publishStatus(*hash);
        });
}

peyvand::storage::PublishResult PeerApp::publish(const std::filesystem::path& path) {
    auto res = callOnStorage(storage_, stopped_,
                             [this, path] { return storage_.service().publishFile(path); });
    notifyUi();
    return res;
}

void PeerApp::publishAsync(const std::filesystem::path& path,
                           std::function<void(const peyvand::storage::PublishResult&)> onDone) {
    std::weak_ptr<bool> aliveWeak = alive_;
    postStorage([this, aliveWeak, path, cb = std::move(onDone)]() mutable {
        if (aliveWeak.expired()) return;
        auto res = storage_.service().publishFile(path);
        notifyUi();
        if (cb) {
            asio::post(context_, [aliveWeak, res = std::move(res), cb = std::move(cb)] {
                if (!aliveWeak.expired()) cb(res);
            });
        }
    });
}

bool PeerApp::sendChat(std::string_view message, std::optional<PeerID> target) {
    if (message.empty()) return false;
    const std::string text(message);
    return onIo([this, text, target] {
        if (target) {
            if (!peer_.sendChannel(*target, ChannelMux::kChat, text)) return false;
            pushChat(ChatEntry{"you -> " + target->short_tag(), text, true});
            return true;
        }
        const auto& established = peer_.peerBook.established();
        if (established.empty()) return false;
        for (const auto& [id, _] : established) {
            peer_.sendChannel(id, ChannelMux::kChat, text);
        }
        pushChat(ChatEntry{"you -> all", text, true});
        return true;
    });
}

DownloadStartResult PeerApp::startDownload(std::string_view idPrefix,
                                           const std::filesystem::path& outPath,
                                           DownloadCallback onComplete) {
    struct PreparedDownload {
        std::string error;
        peyvand::storage::FileManifest manifest;
        std::vector<std::vector<PeerID>> remoteLocations;
        std::map<uint32_t, std::vector<uint8_t>> local;
    };

    const PeerID selfId = peer_.peerId();
    auto prepared = callOnStorage(
        storage_, stopped_, [this, prefix = std::string(idPrefix), selfId]() -> PreparedDownload {
            PreparedDownload prep;
            const auto matches = filesUnsafe(prefix);
            if (matches.empty()) {
                prep.error = "No available file matches that ID prefix.";
                return prep;
            }
            if (matches.size() > 1) {
                prep.error = "Prefix matches several files, use a longer one.";
                return prep;
            }

            prep.manifest = matches[0].manifest;
            const uint32_t chunkCount = prep.manifest.chunkCount();
            auto& svc = storage_.service();
            prep.remoteLocations.resize(chunkCount);

            for (uint32_t i = 0; i < chunkCount; ++i) {
                for (const auto& loc : svc.locationsOf(prep.manifest.fileId, i)) {
                    const auto id = StorageNode::toPeerId(loc);
                    if (!id) continue;
                    if (*id == selfId) {
                        auto data = svc.readLocalChunk(prep.manifest.fileId, i);
                        if (data) prep.local[i] = std::move(*data);
                    } else {
                        prep.remoteLocations[i].push_back(*id);
                    }
                }
            }
            return prep;
        });

    if (!prepared.error.empty()) {
        DownloadStartResult result;
        result.error = std::move(prepared.error);
        return result;
    }

    return onIo([this, selfId, outPath, prep = std::move(prepared),
                 cb = std::move(onComplete)]() mutable {
        DownloadStartResult result;
        if (activeDownload_) {
            result.error = "A download is already running.";
            return result;
        }

        auto job = std::make_shared<DownloadJob>();
        job->manifest = std::move(prep.manifest);
        job->out = outPath;
        const uint32_t chunkCount = job->manifest.chunkCount();

        job->peers.push_back(selfId);
        job->holders.assign(chunkCount, {});

        for (uint32_t i = 0; i < chunkCount; ++i) {
            if (prep.local.contains(i)) job->holders[i].push_back(0);
            for (const auto& id : prep.remoteLocations[i]) {
                if (!peer_.peerBook.isEstablished(id)) continue;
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

        for (uint32_t i = 0; i < chunkCount; ++i) {
            if (job->holders[i].empty()) {
                result.error =
                    "Cannot download: chunk " + std::to_string(i) + " has no reachable holder.";
                return result;
            }
        }

        job->src = std::make_unique<NetworkChunkSource>(
            context_, peer_, storage_, job->manifest.fileId, job->peers, 0, std::move(prep.local));
        job->dl = std::make_unique<Downloader>(
            chunkCount, job->holders, *job->src, static_cast<int>(job->peers.size()),
            [m = job->manifest](uint32_t i, const std::vector<uint8_t>& d) {
                return peyvand::storage::verifyChunk(m, i, d);
            },
            kDownloadTimeout);

        activeDownload_ = job;
        result.started = true;
        result.fileName = job->manifest.name;
        result.chunkCount = chunkCount;
        result.remotePeerCount = job->peers.size() - 1;
        notifyUi();

        std::weak_ptr<bool> aliveWeak = alive_;
        job->thread = std::thread([this, aliveWeak, job, cb = std::move(cb)]() mutable {
            const bool ok = job->dl->run();
            asio::post(context_, [this, aliveWeak, job, ok, cb = std::move(cb)] {
                if (!aliveWeak.expired()) finishDownload(job, ok, cb);
            });
        });
        return result;
    });
}

void PeerApp::finishDownload(const std::shared_ptr<DownloadJob>& job, bool ok,
                             const DownloadCallback& onComplete) {
    if (job->thread.joinable()) job->thread.join();
    job->src->detach();
    if (activeDownload_ == job) activeDownload_.reset();

    DownloadResult result;
    result.ok = ok;
    result.fileName = job->manifest.name;
    result.outputPath = job->out;
    result.lostChunks = job->dl->lost_chunks();

    for (std::size_t p = 0; p < job->peers.size(); ++p) {
        const std::string tag = p == 0 ? "local" : job->peers[p].short_tag();
        result.peerLines.push_back(
            tag + ": served " + std::to_string(job->dl->served_by(static_cast<int>(p))) +
            ", rejected " + std::to_string(job->dl->rejected_by(static_cast<int>(p))));
    }

    if (!ok) {
        result.error = "Download incomplete, no file written.";
    } else {
        try {
            peyvand::storage::assembleFile(
                job->manifest, [&](uint32_t i) { return job->dl->chunk(i); }, job->out);
            spdlog::info("downloaded {} -> {}", result.fileName, result.outputPath.string());
        } catch (const std::exception& e) {
            result.ok = false;
            result.error = std::string("Assembly failed: ") + e.what();
        }
    }

    if (onComplete) onComplete(result);
    notifyUi();
}

void PeerApp::cancelActiveDownload() {
    auto job = std::move(activeDownload_);
    if (!job) return;
    for (std::size_t i = 0; i < job->peers.size(); ++i) {
        job->dl->peerLeft(static_cast<int>(i));
        job->src->peerLeft(job->peers[i]);
    }
    if (job->thread.joinable()) job->thread.join();
    job->src->detach();
}

void PeerApp::tick() {
    storage_.tick();
    if (activeDownload_ != nullptr) notifyUi();
    if (stopped_.load() || statusCheckPending_.exchange(true)) return;
    std::weak_ptr<bool> aliveWeak = alive_;
    storage_.post([this, aliveWeak] {
        if (aliveWeak.expired()) {
            statusCheckPending_.store(false);
            return;
        }
        auto& svc = storage_.service();
        const auto available = svc.availableFiles();
        bool hasPublishing = false;
        for (const auto& f : available) {
            if (svc.publishStatus(f.fileId) == peyvand::storage::PublishStatus::InProgress) {
                hasPublishing = true;
                break;
            }
        }
        const bool changed =
            available.size() != lastFileCount_ || hasPublishing != lastHadPublishing_;
        lastFileCount_ = available.size();
        lastHadPublishing_ = hasPublishing;
        statusCheckPending_.store(false);
        if (changed) notifyUi();
    });
}

void PeerApp::shutdown() {
    if (stopped_.exchange(true)) return;
    NotifyCallback stopCb;
    {
        std::lock_guard<std::mutex> lock(uiMutex_);
        stopCb = onStop_;
    }
    if (stopCb) stopCb();
    auto finish = [this] {
        cancelActiveDownload();
        peer_.GoodbyeAll();
        peer_.saveKnownPeers();
        context_.stop();
    };
    if (ioThreadId_ == std::this_thread::get_id()) finish();
    else
        asio::post(context_, std::move(finish));
}
