#include <iostream>
#include <string>
#include <sstream>

int main() {
    std::string line;
    
    // Read input lines until EOF
    while (std::getline(std::cin, line)) {
        // Parse input key-value pair
        std::istringstream line_stream(line);
        std::string key, value;
        
        // Expect format: key|value
        std::getline(line_stream, key, '|');
        std::getline(line_stream, value);

        // Split value into words
        std::istringstream value_stream(value);
        std::string word;
        
        // For each word, output: original_key|word
        while (value_stream >> word) {
            std::cout << key << "|" << word << std::endl;
        }
    }
    return 0;
}