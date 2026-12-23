#include "tui.hpp"
#include "PeerApp.hpp"

#ifdef PEYVAND_ENABLE_AGENT
#include "AgentService.hpp"
#endif

#include <Sha256.hpp>

#include <ftxui/component/component.hpp>
#include <ftxui/component/screen_interactive.hpp>
#include <ftxui/dom/elements.hpp>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace {

using namespace ftxui;

const char* publishLabel(peyvand::storage::PublishStatus status) {
    switch (status) {
    case peyvand::storage::PublishStatus::Unknown:
        return "synced";
    case peyvand::storage::PublishStatus::InProgress:
        return "publishing";
    case peyvand::storage::PublishStatus::Complete:
        return "complete";
    case peyvand::storage::PublishStatus::Failed:
        return "failed";
    }
    return "unknown";
}

struct TuiState {
    AppSnapshot snap;
    std::vector<ChatEntry> chats;
    std::vector<std::string> logs;

    std::vector<std::string> fileLabels;
    std::vector<std::string> chatTargets{"All"};
    std::vector<std::optional<PeerID>> chatTargetIds{std::nullopt};

    int tab = 0;
    int selectedFile = 0;
    int selectedTarget = 0;

    std::string publishPath;
    std::string downloadId;
    std::string downloadOut;
    std::string lastAutoId;
    std::string chatInput;
#ifdef PEYVAND_ENABLE_AGENT
    std::vector<peyvand::agent::AgentEntry> agentEntries;
    bool agentBusy = false;
    std::string agentInput;
#endif

    std::mutex statusMutex;
    std::string status = "Ready.";
    bool statusError = false;
    std::atomic<bool> dirty{true};

    void setStatus(std::string msg, bool isError = false) {
        std::lock_guard<std::mutex> lock(statusMutex);
        status = std::move(msg);
        statusError = isError;
    }

    std::pair<std::string, bool> getStatus() {
        std::lock_guard<std::mutex> lock(statusMutex);
        return {status, statusError};
    }
};

void syncSelection(TuiState& s) {
    if (s.snap.files.empty()) return;
    s.selectedFile = std::clamp(s.selectedFile, 0, static_cast<int>(s.snap.files.size()) - 1);
    const auto& selected = s.snap.files[static_cast<std::size_t>(s.selectedFile)];
    const std::string hex = peyvand::storage::toHex(selected.manifest.fileId);
    if (hex != s.lastAutoId) {
        s.lastAutoId = hex;
        s.downloadId = hex;
        s.downloadOut = selected.manifest.name;
    }
}

void refreshState(TuiState& s, PeerApp& app) {
    if (!s.dirty.exchange(false)) return;

    s.snap = app.snapshot();
    s.chats = app.chatHistory();
    s.logs = app.logs();

    s.fileLabels.clear();
    for (const auto& f : s.snap.files) {
        s.fileLabels.push_back(peyvand::storage::toHex(f.manifest.fileId).substr(0, 12) + "  " +
                               f.manifest.name + "  (" + std::to_string(f.manifest.fileSize) +
                               " B, " + std::to_string(f.manifest.chunkCount()) + " ch)");
    }

    s.chatTargets = {"All"};
    s.chatTargetIds = {std::nullopt};
    for (const auto& p : s.snap.peers) {
        s.chatTargets.push_back(p.id.short_tag());
        s.chatTargetIds.push_back(p.id);
    }
    s.selectedTarget = std::clamp(s.selectedTarget, 0, static_cast<int>(s.chatTargets.size()) - 1);
    syncSelection(s);
}

InputOption singleLineInput(std::function<void()> onEnter) {
    InputOption opt = InputOption::Default();
    opt.multiline = false;
    opt.on_enter = std::move(onEnter);
    return opt;
}

Element renderSelectedDetails(const TuiState& s) {
    if (s.snap.files.empty()) { return text("Select a file to inspect chunk holders.") | dim; }
    const auto idx = static_cast<std::size_t>(
        std::clamp(s.selectedFile, 0, static_cast<int>(s.snap.files.size()) - 1));
    const auto& f = s.snap.files[idx];
    const std::string hex = peyvand::storage::toHex(f.manifest.fileId);

    Elements lines;
    lines.push_back(text("Name:   " + f.manifest.name) | bold);
    lines.push_back(text("ID:     " + hex));
    lines.push_back(text("Size:   " + std::to_string(f.manifest.fileSize) + " B (" +
                         std::to_string(f.manifest.chunkCount()) + " chunks, " +
                         publishLabel(f.publishStatus) + ")"));
    lines.push_back(separator());
    for (std::size_t c = 0; c < f.holders.size(); ++c) {
        std::string row = "chunk " + std::to_string(c) + ":";
        for (const auto& h : f.holders[c])
            row += " " + h.short_tag();
        if (c < f.localChunks.size() && f.localChunks[c]) row += " [local]";
        lines.push_back(text(row));
    }
    return vbox(std::move(lines)) | yframe | flex;
}

#ifdef PEYVAND_ENABLE_AGENT
void appendMultiline(Elements& out, const std::string& prefix, const std::string& body,
                     Decorator style) {
    std::istringstream stream(body);
    std::string line;
    bool first = true;
    const std::string indent(prefix.size(), ' ');
    while (std::getline(stream, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        out.push_back(hbox({
            text(first ? prefix : indent) | style,
            paragraph(line) | style | flex,
        }));
        first = false;
    }
    if (first) out.push_back(text(prefix) | style);
}
#endif

} //namespace

void runTui(PeerApp& app) {
    TuiState state;
    auto screen = ScreenInteractive::FullscreenAlternateScreen();
#ifdef PEYVAND_ENABLE_AGENT
    peyvand::agent::AgentService agent(app);
    agent.setOnUpdate([&] {
        state.dirty = true;
        screen.PostEvent(Event::Custom);
    });
#endif

    app.setOnUpdate([&] {
        state.dirty = true;
        screen.PostEvent(Event::Custom);
    });
    app.setOnStop(screen.ExitLoopClosure());

    auto doPublish = [&] {
        if (state.publishPath.empty()) {
            state.setStatus("Enter a local file path to publish.", true);
            return;
        }
        const auto res = app.publish(state.publishPath);
        if (!res.started) {
            state.setStatus("Publish failed: " + res.error, true);
        } else {
            state.setStatus("Publishing as " + peyvand::storage::toHex(res.fileId).substr(0, 12) +
                            "...");
            state.publishPath.clear();
            state.dirty = true;
        }
    };

    auto doDownload = [&] {
        if (state.downloadId.empty() || state.downloadOut.empty()) {
            state.setStatus("Enter both a file ID/prefix and a save path.", true);
            return;
        }
        const auto res =
            app.startDownload(state.downloadId, state.downloadOut, [&](const DownloadResult& done) {
                if (done.ok) {
                    state.setStatus("Downloaded " + done.fileName + " -> " +
                                    done.outputPath.string() +
                                    " (lost: " + std::to_string(done.lostChunks) + ")");
                } else {
                    state.setStatus(done.error, true);
                }
                state.dirty = true;
                screen.PostEvent(Event::Custom);
            });
        if (!res.started) {
            state.setStatus(res.error, true);
        } else {
            state.setStatus("Downloading " + res.fileName + " (" + std::to_string(res.chunkCount) +
                            " chunks from " + std::to_string(res.remotePeerCount) + " peer(s))...");
            state.dirty = true;
        }
    };

    auto doSendChat = [&] {
        if (state.chatInput.empty()) return;
        const auto targetIdx = static_cast<std::size_t>(
            std::clamp(state.selectedTarget, 0, static_cast<int>(state.chatTargetIds.size()) - 1));
        if (app.sendChat(state.chatInput, state.chatTargetIds[targetIdx])) {
            state.chatInput.clear();
            state.dirty = true;
        } else {
            state.setStatus("No reachable peer to send chat message.", true);
        }
    };

    //Navigation & header controls
#ifdef PEYVAND_ENABLE_AGENT
    static const std::vector<std::string> kTabNames{"Files", "Peers", "Chat", "Logs", "Agent"};
#else
    static const std::vector<std::string> kTabNames{"Files", "Peers", "Chat", "Logs"};
#endif
    auto tabToggle = Toggle(&kTabNames, &state.tab);
    auto quitBtn = Button("Quit", screen.ExitLoopClosure(), ButtonOption::Ascii());
    auto headerBar = Container::Horizontal({tabToggle, quitBtn});

    //Files tab
    auto pubInput = Input(&state.publishPath, "/path/to/file", singleLineInput(doPublish));
    auto pubBtn = Button("Publish", doPublish, ButtonOption::Ascii());
    MenuOption fileMenuOpt = MenuOption::Vertical();
    fileMenuOpt.on_change = [&] { syncSelection(state); };
    auto fileMenu = Menu(&state.fileLabels, &state.selectedFile, std::move(fileMenuOpt));
    auto dlIdInput = Input(&state.downloadId, "file ID or prefix", singleLineInput(doDownload));
    auto dlOutInput = Input(&state.downloadOut, "output path", singleLineInput(doDownload));
    auto dlBtn = Button("Download", doDownload, ButtonOption::Ascii());

    auto filesTab = Container::Vertical({
        Container::Horizontal({pubInput, pubBtn}),
        fileMenu,
        Container::Horizontal({dlIdInput, dlOutInput, dlBtn}),
    });

    //Peers tab (view-only, focusable placeholder container)
    auto peersTab = Renderer([] { return emptyElement(); });

    //Chat tab
    auto targetToggle = Toggle(&state.chatTargets, &state.selectedTarget);
    auto chatInput = Input(&state.chatInput, "type message...", singleLineInput(doSendChat));
    auto sendBtn = Button("Send", doSendChat, ButtonOption::Ascii());
    auto chatTab = Container::Vertical({
        targetToggle,
        Container::Horizontal({chatInput, sendBtn}),
    });

    //Logs tab
    auto logsTab = Renderer([] { return emptyElement(); });

#ifdef PEYVAND_ENABLE_AGENT
    auto doAskAgent = [&] {
        if (state.agentInput.empty()) return;
        if (agent.ask(state.agentInput)) {
            state.agentInput.clear();
            state.dirty = true;
        } else {
            state.setStatus("Agent is busy — wait for the current reply.", true);
        }
    };
    auto agentInput =
        Input(&state.agentInput, "ask e.g. what are all the peers?", singleLineInput(doAskAgent));
    auto agentSendBtn = Button("Send", doAskAgent, ButtonOption::Ascii());
    auto agentTab = Container::Horizontal({agentInput, agentSendBtn});

    auto tabContainer =
        Container::Tab({filesTab, peersTab, chatTab, logsTab, agentTab}, &state.tab);
#else
    auto tabContainer = Container::Tab({filesTab, peersTab, chatTab, logsTab}, &state.tab);
#endif
    auto root = Container::Vertical({headerBar, tabContainer});

    auto ui = Renderer(root, [&] {
        refreshState(state, app);
#ifdef PEYVAND_ENABLE_AGENT
        state.agentEntries = agent.transcript();
        state.agentBusy = agent.busy();
#endif

        auto header = hbox({
            text(" peyvand ") | bold,
            text(" | id:" + state.snap.selfTag),
            text(" | port:" + std::to_string(state.snap.port)),
            text(" | peers:" + std::to_string(state.snap.peers.size())),
            text(" | files:" + std::to_string(state.snap.files.size())),
            text(state.snap.downloading ? " | downloading: " + state.snap.activeDownloadName
                                        : " | idle") |
                dim,
            filler(),
            tabToggle->Render(),
            text(" "),
            quitBtn->Render(),
        });

        Element body;
        if (state.tab == 0) {
            auto publishRow = hbox({
                text(" Publish: "),
                pubInput->Render() | flex,
                text(" "),
                pubBtn->Render(),
            });
            auto filesPane =
                vbox({
                    text(" Synced Files (" + std::to_string(state.snap.files.size()) + ")") | bold,
                    separator(),
                    state.fileLabels.empty() ? (text(" No shared files yet.") | dim | flex)
                                             : (fileMenu->Render() | yframe | flex),
                }) |
                flex;
            auto detailsPane = vbox({
                                   text(" Details & Chunks") | bold,
                                   separator(),
                                   renderSelectedDetails(state),
                               }) |
                               flex;
            auto downloadRow = hbox({
                text(" ID: "),
                dlIdInput->Render() | size(WIDTH, EQUAL, 24),
                text(" Save: "),
                dlOutInput->Render() | flex,
                text(" "),
                dlBtn->Render(),
            });
            body = vbox({
                publishRow | border,
                hbox({filesPane | border, detailsPane | border}) | flex,
                downloadRow | border,
            });
        } else if (state.tab == 1) {
            Elements rows;
            rows.push_back(
                text("Self: " + state.snap.selfId + " (port " + std::to_string(state.snap.port) +
                     ", local chunks: " + std::to_string(state.snap.localChunkCount) + ")") |
                bold);
            rows.push_back(separator());
            if (state.snap.peers.empty()) {
                rows.push_back(text("No established peers.") | dim);
            } else {
                for (const auto& p : state.snap.peers) {
                    rows.push_back(text(p.id.short_tag() + "  " + p.id.to_string() + "  " +
                                        p.endpoint.address().to_string() + ":" +
                                        std::to_string(p.endpoint.port())));
                }
            }
            body =
                vbox({
                    text(" Established Peers (" + std::to_string(state.snap.peers.size()) + ")") |
                        bold,
                    separator(),
                    vbox(std::move(rows)) | yframe | flex,
                }) |
                border;
        } else if (state.tab == 2) {
            Elements msgs;
            if (state.chats.empty()) {
                msgs.push_back(text("No messages yet.") | dim);
            } else {
                for (const auto& c : state.chats) {
                    auto line = text("[" + c.sender + "] " + c.text);
                    if (c.outgoing) line = line | color(Color::Green);
                    msgs.push_back(line);
                }
                msgs.back() = msgs.back() | focus;
            }
            body = vbox({
                hbox({text(" To: "), targetToggle->Render()}) | border,
                vbox(std::move(msgs)) | yframe | flex | border,
                hbox({text(" Msg: "), chatInput->Render() | flex, text(" "), sendBtn->Render()}) |
                    border,
            });
        } else if (state.tab == 3) {
            Elements lines;
            if (state.logs.empty()) {
                lines.push_back(text("No log entries.") | dim);
            } else {
                for (const auto& l : state.logs)
                    lines.push_back(text(l));
                lines.back() = lines.back() | focus;
            }
            body = vbox({
                       text(" Logs") | bold,
                       separator(),
                       vbox(std::move(lines)) | yframe | flex,
                   }) |
                   border;
#ifdef PEYVAND_ENABLE_AGENT
        } else {
            const std::string statusText =
                !agent.configured() ? "not configured (set PEYVAND_AGENT_URL & PEYVAND_AGENT_MODEL)"
                                    : (state.agentBusy ? "thinking..." : "model: " + agent.model());
            Elements entries;
            if (state.agentEntries.empty()) {
                entries.push_back(
                    text("Ask things like: \"what are all the peers?\" or \"list shared files\".") |
                    dim);
            } else {
                for (const auto& e : state.agentEntries) {
                    if (e.role == "you") {
                        appendMultiline(entries, "[you] ", e.text, bold);
                    } else if (e.role == "tool") {
                        appendMultiline(entries, "[tool] ", e.text, color(Color::Cyan));
                    } else if (e.role == "agent") {
                        appendMultiline(entries, "[agent] ", e.text, color(Color::Green));
                    } else {
                        appendMultiline(entries, "[error] ", e.text, color(Color::Red));
                    }
                }
                entries.back() = entries.back() | focus;
            }
            body = vbox({
                hbox({text(" Agent") | bold, filler(),
                      text(statusText + " ") |
                          color(!agent.configured()
                                    ? Color::Yellow
                                    : (state.agentBusy ? Color::Cyan : Color::White))}) |
                    border,
                vbox(std::move(entries)) | yframe | flex | border,
                hbox({text(" Ask: "), agentInput->Render() | flex, text(" "),
                      agentSendBtn->Render()}) |
                    border,
            });
#endif
        }

        const auto [msg, isErr] = state.getStatus();
        auto footer = hbox({
            text(" " + msg) | color(isErr ? Color::Red : Color::Green),
            filler(),
            text("Tab: next | Enter: action | Quit/Ctrl-C: exit ") | dim,
        });

        return vbox({header | border, body | flex, footer});
    });

    screen.Loop(ui);
#ifdef PEYVAND_ENABLE_AGENT
    agent.setOnUpdate({});
    agent.stop();
#endif
    app.setOnUpdate({});
    app.setOnStop({});
}
