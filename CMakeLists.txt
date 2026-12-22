cmake_minimum_required(VERSION 4.00)
project(peyvand VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(PEYVAND_BUILD_TESTS "Build Peyvand tests" OFF)
option(PEYVAND_ENABLE_AGENT "Build Peyvand with LLM agent support" OFF)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")

include(CompilerWarnings)
include(Dependencies)

add_subdirectory(proto)
add_subdirectory(libs)
add_subdirectory(apps)

if(PEYVAND_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
