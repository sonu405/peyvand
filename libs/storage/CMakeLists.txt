add_library(peyvand_storage STATIC
    model/Manifest.cpp
    model/Placement.cpp
    model/Bitfield.cpp
    persistence/ChunkStore.cpp
    persistence/MetadataDb.cpp
    core/Context.cpp
    core/Inventory.cpp
    protocol/WireCodec.cpp
    components/ChunkServer.cpp
    components/Publisher.cpp
    components/Fetcher.cpp
    components/Downloader.cpp
    components/Syncer.cpp
    components/Rebalancer.cpp
    Storage.cpp
)
add_library(peyvand::storage ALIAS peyvand_storage)

target_include_directories(peyvand_storage PUBLIC
    .
    model
    persistence
    protocol
    core
    components
)

target_link_libraries(peyvand_storage
    PUBLIC 
        SQLiteCpp
        peyvand::util
        peyvand::core
        peyvand::proto
)

peyvand_set_warnings(peyvand_storage)
