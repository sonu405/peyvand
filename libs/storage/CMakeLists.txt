find_package(OpenSSL REQUIRED)
find_package(SQLiteCpp REQUIRED)

add_library(peyvand_storage STATIC
    src/Sha256.cpp
    src/Chunker.cpp
    src/Placement.cpp
    src/ChunkStore.cpp
    src/MetadataDb.cpp
    src/StorageService.cpp
)
add_library(peyvand::storage ALIAS peyvand_storage)

target_include_directories(peyvand_storage PUBLIC include)

target_link_libraries(peyvand_storage
    PUBLIC SQLiteCpp
    PRIVATE OpenSSL::Crypto peyvand::storage_proto
)

target_compile_options(peyvand_storage PRIVATE -Wall -Wextra -Wpedantic)
