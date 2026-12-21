#include "Peer.hpp"
#include "PeerApp.hpp"
#include "StorageNode.hpp"
#include "commands.hpp"
#include "tui.hpp"

#include <CLI/CLI.hpp>
#include <Migrations.hpp>
#include <asio.hpp>
#include <peyvand/messages.pb.h>
#include <spdlog/spdlog.h>
#include <sqlite3.h>

#include <filesystem>
#include <string>
#include <thread>

int main(int argc, char** argv) {
    GOOGLE_PROTOBUF_VERIFY_VERSION;

    CLI::App app{"peyvand peer"};
    std::string data_dir_arg;
    uint16_t port = 9000;
    std::string bootstrap_file_path;
    bool cli_mode = false;

    app.add_option("--data-dir", data_dir_arg, "Directory holding this peer's state")->required();
    app.add_option("--port", port, "UDP port to bind")->check(CLI::Range(1024, 65535));
    app.add_option("--bootstrap_file", bootstrap_file_path,
                   "File listing bootstrap peers, one ip:port per line")
        ->check(CLI::ExistingFile);
    app.add_flag("--cli", cli_mode, "Run plain line-based CLI instead of the FTXUI interface");
    CLI11_PARSE(app, argc, argv);

    try {
        const auto data_dir = std::filesystem::absolute(data_dir_arg);
        std::filesystem::create_directories(data_dir);

        SQLite::Database db((data_dir / "database.sqlite").string(),
                            SQLite::OPEN_READWRITE | SQLite::OPEN_CREATE);
        migrate(db);

        asio::io_context ctx;
        Peer peer(ctx, port, db);
        StorageNode storage(ctx, peer, data_dir / "storage");
        PeerApp peerApp(ctx, peer, storage);

        if (!cli_mode) peerApp.installLogSink();

        spdlog::info("state directory: {}", data_dir.string());
        storage.recover();
        peer.loadKnownPeers();

        if (!bootstrap_file_path.empty()) {
            for (const auto& ep : peer.load_bootstrap_file(bootstrap_file_path)) {
                peer.peerBook.addCandidate(ep);
            }
        }

        asio::signal_set signals(ctx, SIGINT, SIGTERM);
        signals.async_wait([&](const asio::error_code& error, int signal_number) {
            if (error) return;
            spdlog::info("signal {} received, stopping", signal_number);
            peerApp.shutdown();
        });

        asio::co_spawn(ctx, peer.handleReq(), asio::detached);
        asio::co_spawn(ctx, peer.probeLoop(), asio::detached);
        asio::co_spawn(ctx, peer.heartBeatsLoop(), asio::detached);
        asio::co_spawn(ctx, peer.pexLoop(), asio::detached);
        asio::co_spawn(ctx, peer.reliableLoop(), asio::detached);
        asio::co_spawn(
            ctx,
            [&peerApp]() -> asio::awaitable<void> {
                asio::steady_timer timer(co_await asio::this_coro::executor);
                for (;;) {
                    timer.expires_after(std::chrono::milliseconds(500));
                    auto [error] = co_await timer.async_wait(asio::as_tuple(asio::use_awaitable));
                    if (error) co_return;
                    peerApp.tick();
                }
            },
            asio::detached);

        if (cli_mode) {
            asio::co_spawn(ctx, commandLoop(peerApp), asio::detached);
            ctx.run();
        } else {
            std::thread netThread([&ctx] { ctx.run(); });
            runTui(peerApp);
            peerApp.shutdown();
            if (netThread.joinable()) netThread.join();
        }
    } catch (const std::exception& e) {
        spdlog::critical("fatal: {}", e.what());
        return 1;
    }
}
