#include <iostream>
#include <sstream>
#include <string>
#include <vector>

int main() {
    std::string line;
    std::string filterPattern;
    std::getline(std::cin, filterPattern);

    // Scheme: X,Y,OBJECTID,Sign_Type,...
    int OBJECTID_INDEX = 2;
    int SIGN_TYPE_INDEX = 3;

    while (std::getline(std::cin, line)) {
        std::stringstream ss(line);
        std::string key, value;
        std::vector<std::string> columns;
        
        std::istringstream line_stream(line);
        std::string key, value;
        std::getline(line_stream, key, '|');
        std::getline(line_stream, value);

        // Split the line by ;
        while (std::getline(ss, value, ';')) {
            columns.push_back(value);
        }

        // Check if the line contains the filter pattern
        bool containsPattern = false;
        for (const auto& col : columns) {
            if (col.find(filterPattern) != std::string::npos) {
                containsPattern = true;
                break;
            }
        }

        // If pattern is found, output OBJECTID and Sign_Type
        if (containsPattern && columns.size() > std::max(OBJECTID_INDEX, SIGN_TYPE_INDEX)) {
            std::cout << columns[OBJECTID_INDEX] << "|" << columns[SIGN_TYPE_INDEX] << std::endl;
        }
    }

    return 0;
}
