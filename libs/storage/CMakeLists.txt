add_library(peyvand_storage STATIC
    src/Chunker.cpp
    src/Placement.cpp
    src/ChunkStore.cpp
    src/MetadataDb.cpp
    src/StorageService.cpp
)
add_library(peyvand::storage ALIAS peyvand_storage)

target_include_directories(peyvand_storage PUBLIC include)

target_link_libraries(peyvand_storage
    PUBLIC 
        SQLiteCpp
        peyvand::util
    PRIVATE 
        peyvand::core
        OpenSSL::Crypto 
        peyvand::proto 
        unofficial-sodium::sodium
)

peyvand_set_warnings(peyvand_storage)
