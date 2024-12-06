#include <iostream>
#include <string>

int main() {
    std::string line;
    // Read from stdin until EOF
    while (std::getline(std::cin, line)) {
        // Simply output the line to stdout
        std::cout << line << std::endl;
    }

    return 0;
}
