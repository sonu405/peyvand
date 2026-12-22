cmake_minimum_required(VERSION 4.00)
project(peyvand VERSION 0.1.0 LANGUAGES CXX)

# Point git at the repo's hooks so they are active for everyone who configures the project.
# Skipped when building outside a git checkout (source tarballs, CI archives).
if(EXISTS "${CMAKE_SOURCE_DIR}/.git")
  execute_process(
    COMMAND git config core.hooksPath .githooks
    WORKING_DIRECTORY "${CMAKE_SOURCE_DIR}"
    RESULT_VARIABLE hooks_result
    OUTPUT_QUIET ERROR_QUIET)
  if(NOT hooks_result EQUAL 0)
    message(WARNING "Could not enable git hooks (is git installed?)")
  endif()
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(PEYVAND_BUILD_TESTS "Build Peyvand tests" OFF)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_SOURCE_DIR}/cmake")

include(CompilerWarnings)
include(Dependencies)
include(Sanitizers)

add_subdirectory(proto)
add_subdirectory(libs)
add_subdirectory(apps)

if(PEYVAND_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
