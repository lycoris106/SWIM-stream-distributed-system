#include <iostream>
#include <fstream>
#include <string>

int main() {
    const std::string tmp_file = "tmp_line_count.tmp";
    int total_count = 0;

    // Check if the file exists and read the current total count
    std::ifstream infile(tmp_file);
    if (infile.is_open()) {
        infile >> total_count;
        infile.clse();
    } else {o
        // If the file doesn't exist, assume the line count is 0
        total_count = 0;
    }

    int current_count = 0;
    std::string line;

    // Read lines from stdin and count them
    while (std::getline(std::cin, line)) {
        ++current_count;
    }

    // Update total line count
    total_count += current_count;

    // Write the updated count back to the file
    std::ofstream outfile(tmp_file);
    if (outfile.is_open()) {
        outfile << total_count;
        outfile.close();
    } else {
        std::cerr << "Error: Could not open file to write line count!" << std::endl;
        return 1;
    }

    // Output the result to stdout
    std::cout << "total_count|" << total_count << std::endl;

    return 0;
}
