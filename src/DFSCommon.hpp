#ifndef DFS_COMMON_HPP
#define DFS_COMMON_HPP

#include <boost/asio.hpp>
#include <openssl/sha.h>
#include <iostream>
#include <fstream>
#include <vector>
#include <filesystem>

#define DFS_PORT 4321
#define CHUNK_SIZE 64
#define RECOVER_CHUNK 4096
//#define CHUNK_SIZE 32 * 1024

struct FileInfo {
    std::vector<std::pair<std::string, bool>> shards;
};

inline unsigned int SHA1(const std::string& ip_address) {
    // Concatenate IP and port
    std::string input = ip_address;
    
    // SHA-1 hash result (160 bits = 20 bytes)
    unsigned char hash[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(input.c_str()), input.size(), hash);

    // Convert the first byte of the SHA-1 hash to an integer and take the 8 least significant bits
    unsigned int truncated_hash = hash[0] & 0xFF;  // Mask the first 8 bits (0xFF)

    return truncated_hash;
}

inline std::vector<char> read_file_chunk(std::ifstream& file, std::size_t chunk_size) {
    std::vector<char> buffer(chunk_size);
    file.read(buffer.data(), buffer.size());
    buffer.resize(file.gcount());
    return buffer;
}

inline void write_file_chunk(const std::string& file_path, const char* data, std::size_t length) {
    std::ofstream file(file_path, std::ios::binary | std::ios::app);
    if (file) {
        file.write(data, length);
    } 
    else {
        std::cerr << "Failed to write to file: " << file_path << std::endl;
    }
}

inline void delete_file(const std::string& file_path) {
    if (std::remove(file_path.c_str()) != 0) {
        std::cerr << "Failed to delete file: " << file_path << std::endl;
    }
}

#endif // DFS_COMMON_HPP