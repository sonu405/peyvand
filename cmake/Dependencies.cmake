find_package(Threads REQUIRED)

# --- Asio (standalone) ---
find_package(asio CONFIG QUIET)           # vcpkg provides this
if(NOT TARGET asio::asio)                 # system package: header-only fallback
  find_path(ASIO_INCLUDE_DIR asio.hpp REQUIRED)
  add_library(asio::asio INTERFACE IMPORTED)
  target_include_directories(asio::asio INTERFACE "${ASIO_INCLUDE_DIR}")
  target_link_libraries(asio::asio INTERFACE Threads::Threads)
endif()
target_compile_definitions(asio::asio INTERFACE ASIO_STANDALONE)

# --- Protobuf ---
find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  find_package(Protobuf MODULE REQUIRED) # system packages may provide FindProtobuf only
endif()

# --- SQLite ---
find_package(unofficial-sqlite3 CONFIG QUIET)
if(NOT TARGET unofficial::sqlite3::sqlite3)
  find_package(SQLite3 REQUIRED)
  add_library(unofficial::sqlite3::sqlite3 INTERFACE IMPORTED)
  target_link_libraries(unofficial::sqlite3::sqlite3 INTERFACE SQLite::SQLite3)
endif()

# --- SQLiteCpp ---                       # wrapper for sqlite3
find_package(SQLiteCpp CONFIG REQUIRED)

# --- spdlog ---
find_package(spdlog CONFIG REQUIRED)      # gives spdlog::spdlog

# -- cli11 ---
find_package(CLI11 CONFIG REQUIRED)

# --- OpenSSL (SHA-256 for the storage library) ---
find_package(OpenSSL REQUIRED)

# --- FTXUI (terminal UI) ---
find_package(ftxui CONFIG REQUIRED)

# --- Optional LLM agent support ---
if(PEYVAND_ENABLE_AGENT)
  find_package(nlohmann_json CONFIG REQUIRED)
  find_package(httplib CONFIG REQUIRED)
endif()
