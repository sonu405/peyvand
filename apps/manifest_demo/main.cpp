#include "Manifest.hpp"

#include <algorithm>
#include <exception>
#include <iostream>

using namespace peyvand::storage;

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: manifest_demo <file>\n";
        return 1;
    }
    try {
        FileManifest manifest = FileManifest::build(argv[1]);
        std::cout << "name        : " << manifest.name << "\n";
        std::cout << "file size   : " << manifest.fileSize << " bytes\n";
        std::cout << "chunk size  : " << manifest.chunkSize << " bytes\n";
        std::cout << "chunk count : " << manifest.chunkCount() << "\n";
        std::cout << "file id     : " << toHex(manifest.fileId) << "\n";

        uint32_t shown = std::min<uint32_t>(manifest.chunkCount(), 5);
        for (uint32_t i = 0; i < shown; ++i) {
            std::cout << "chunk " << i << " (" << manifest.chunkLength(i)
                      << " bytes): " << toHex(manifest.chunkHashes[i]).substr(0, 16) << "...\n";
        }
        if (manifest.chunkCount() > shown) { std::cout << "...\n"; }
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
