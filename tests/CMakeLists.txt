find_package(Catch2 3 REQUIRED)
include(Catch)

add_executable(peyvand_tests
  test_core.cpp
  test_storage.cpp
)

target_link_libraries(peyvand_tests
  PRIVATE
    peyvand::core
    peyvand::storage
    peyvand::proto
    asio::asio
    spdlog::spdlog
    Catch2::Catch2WithMain
)

peyvand_set_warnings(peyvand_tests)

catch_discover_tests(peyvand_tests)
