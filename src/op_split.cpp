#include <iostream>
#include <string>
#include <sstream>

int main() {
    std::string line;
    
    if (std::getline(std::cin, line)) {  // Read only first line
        std::istringstream line_stream(line);
        std::string key, value;
        
        std::getline(line_stream, key, '|');
        std::getline(line_stream, value);

        std::istringstream value_stream(value);
        std::string word;
        
        while (value_stream >> word) {
            std::cout << word << "|" << 1 << std::endl;
        }
    }
    return 0;
}