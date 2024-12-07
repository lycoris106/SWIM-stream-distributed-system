#include <iostream>
#include <fstream>
#include <string>
#include <sstream>
#include <unordered_map>

int main() {
    std::string line;
    std::string key;
    std::string value;
    std::string state_file_path;
    int latest_count = 0;

    // Read the first line to get the target key
    // if (std::getline(std::cin, line)) {
    //     std::istringstream line_stream(line);
    //     std::getline(line_stream, key, '|');
    //     std::getline(line_stream, value);
    // }

    // Read the second line to get the state file path
    if (std::getline(std::cin, line)) {
        std::istringstream line_stream(line);
        std::getline(line_stream, state_file_path);
    }

    // Read the state file to get the latest count
    std::unordered_map<std::string, int> key_counts;
    std::ifstream state_file(state_file_path);
    if (state_file.is_open()) {
        std::string file_line;
        std::getline(state_file, file_line); // Read the first line
        
        while (std::getline(state_file, file_line)) {
            int id, numTuples;
            std::stringstream ss(file_line);
            ss >> id >> numTuples;
            for (int i = 0; i < numTuples; i++) {
                std::getline(state_file, file_line);
                std::istringstream file_line_stream(file_line);
                std::string file_key, file_value;
                std::getline(file_line_stream, file_key, '|');
                std::getline(file_line_stream, file_value);

                // if (file_key == key) {
                //     latest_count = std::stoi(file_value); // Update the latest count
                // }
                try {
                    key_counts[file_key] = std::stoi(file_value);
                } catch (std::invalid_argument& e) {
                    throw std::runtime_error("Invalid value in state file");
                }
            }
        }
        
        state_file.close();
    }

    // std::cout << key << "|" << (latest_count + 1) << std::endl;
    while (std::getline(std::cin, line)) {
        std::istringstream line_stream(line);
        std::getline(line_stream, key, '|');
        std::getline(line_stream, value);
        try {
            key_counts[key] += std::stoi(value);
        } catch (std::invalid_argument& e) {
            throw std::runtime_error("Invalid value in input stream");
        }
        std::cout << key << "|" << key_counts[key] << std::endl;
    }

    return 0;
}