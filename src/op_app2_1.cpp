#include <iostream>
#include <string>
#include <sstream>
#include <map>
#include <vector>

// Split string by delimiter
std::vector<std::string> split(const std::string& str, char delim) {
    std::vector<std::string> tokens;
    std::stringstream ss(str);
    std::string token;
    while (std::getline(ss, token, delim)) {
        tokens.push_back(token);
    }
    return tokens;
}

int main() {
    std::string target_sign_post;
    std::getline(std::cin, target_sign_post);

    // Define column indices
    const int SIGN_POST_COL = 6;  // Sign_Post is the 7th column (0-based index)
    const int CATEGORY_COL = 8;   // Category is the 9th column

    // Store category counts
    // std::map<std::string, int> category_counts;

    std::string line;

    // Process each line
    while (std::getline(std::cin, line)) {
        std::istringstream line_stream(line);
        std::string key, value;
        std::getline(line_stream, key, '|');
        std::getline(line_stream, value);

        std::vector<std::string> fields = split(value, ';');

        // If Sign_Post matches target, increment category count
        if (fields[SIGN_POST_COL] == target_sign_post) {
            std::cout << fields[CATEGORY_COL] << "|" << 1 << std::endl;
        } 
    }


    return 0;
}