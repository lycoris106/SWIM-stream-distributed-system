#include <iostream>
#include <string>

int main() {
    std::string line;

    while (std::getline(std::cin, line)) {
        std::size_t separator_pos = line.find('|');
        if (separator_pos != std::string::npos) {
            std::string key = line.substr(0, separator_pos);
            std::string value = line.substr(separator_pos + 1);
            std::string value2 = value + 'x';
            std::cout << key << '|' << value2 << std::endl;
        }
    }

    return 0;
}