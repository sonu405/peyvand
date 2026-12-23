find_package(fmt CONFIG REQUIRED)

add_executable(peyvand_peer
    src/main.cpp
    src/peer.cpp
    src/StorageNode.cpp
    src/PeerApp.cpp
    src/commands.cpp
    src/tui.cpp
)

target_include_directories(peyvand_peer
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(peyvand_peer
    PRIVATE
        peyvand::proto
        peyvand::core
        peyvand::storage
        fmt::fmt
        unofficial::sqlite3::sqlite3
        asio::asio
        SQLiteCpp
        spdlog::spdlog
        CLI11::CLI11
        ftxui::dom
        ftxui::screen
        ftxui::component
)

if(PEYVAND_ENABLE_AGENT)
    target_sources(peyvand_peer PRIVATE
        src/AgentTools.cpp
        src/AgentService.cpp
    )
    target_link_libraries(peyvand_peer PRIVATE
        nlohmann_json::nlohmann_json
        httplib::httplib
        OpenSSL::SSL
        OpenSSL::Crypto
    )
    target_compile_definitions(peyvand_peer PRIVATE
        PEYVAND_ENABLE_AGENT=1
        CPPHTTPLIB_OPENSSL_SUPPORT
    )
endif()

peyvand_set_warnings(peyvand_peer)



