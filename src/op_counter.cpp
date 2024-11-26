#include <iostream>
#include <string>
#include <sstream>

int main() {
    std::string line;
    int count = 0;
    
    // Read input lines until EOF and count them
    while (std::getline(std::cin, line)) {
        // Increment counter for each line, regardless of content
        count++;
    }
    
    // Output single pair: wordcount|count
    std::cout << "wordcount|" << count << std::endl;
    
    return 0;
}