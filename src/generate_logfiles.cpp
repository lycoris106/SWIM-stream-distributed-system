#include <iostream>
#include <fstream>
#include <sstream>
#include <random>
#include <ctime>
#include <iomanip>

std::string generateTimestamp() {
    std::tm start_tm = {};
    std::tm end_tm = {};
    std::istringstream s_start("2024-09-01 10:00:00");
    std::istringstream s_end("2024-09-01 20:00:00");
    s_start >> std::get_time(&start_tm, "%Y-%m-%d %H:%M:%S");
    s_end >> std::get_time(&end_tm, "%Y-%m-%d %H:%M:%S");

    // Convert to time_t
    std::time_t start_time = std::mktime(&start_tm);
    std::time_t end_time = std::mktime(&end_tm);

    std::mt19937 gen(std::random_device{}());
    std::uniform_int_distribution<std::time_t> distr(start_time, end_time);
    std::time_t random_time = distr(gen);

    std::tm random_tm = *std::localtime(&random_time);
    char buf[20];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &random_tm);
    return std::string(buf);
}

std::string generateLogTag() {
    std::vector<std::string> tags = {"INFO", "DEBUG", "WARNING", "ERROR", "CRITICAL"};
    std::vector<double> prob{5.0, 3.0, 1.0, 0.1, 0.03};
    std::mt19937 gen(std::random_device{}());
    std::discrete_distribution<std::size_t> distr{prob.begin(), prob.end()};
    return tags[distr(gen)];
}

std::string generateLogMessage() {
    std::vector<std::string> messages = {
        "Frequent user login", "Frequent user logout", "Error reading file", "Rare user added", "Rare user removed"
    };
    std::vector<double> prob{5.0, 5.0, 1.0, 0.03, 0.03};
    std::mt19937 gen(std::random_device{}());
    std::discrete_distribution<std::size_t> distr{prob.begin(), prob.end()};
    return messages[distr(gen)];
}

std::string generateLogEntry() {
    std::vector<double> prob{5.0, 0.5};
    std::mt19937 gen(std::random_device{}());
    std::discrete_distribution<std::size_t> distr{prob.begin(), prob.end()};
    if (distr(gen) == 0) {
        return generateTimestamp() + " " + generateLogTag() + ": " + generateLogMessage();
    } else {
        const std::string characters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
        std::uniform_int_distribution<> distr2(0, characters.size() - 1);

        std::string randomString;
        for (size_t i = 0; i < 30; ++i) {
            randomString += characters[distr2(gen)];
        }
        return randomString;
    }

}

void generateLogFile(const std::string& filename, int numEntries) {

    std::ofstream logFile(filename);
    if (!logFile.is_open()) {
        std::cerr << "Error opening file: " << filename << std::endl;
        return;
    }

    for (int i = 0; i < numEntries; ++i) {
        logFile << generateLogEntry() << std::endl;
    }

    logFile.close();
}

int main() {
    int n = 10;
    for (int i = 1; i <= n; ++i) {
        std::stringstream ss;
        ss << "../log/machine.";
        ss << std::setw(2) << std::setfill('0') << i;
        ss << ".log";
        std::string filename = ss.str();
        generateLogFile(filename, 500);
    }

    std::cout << n << " " << "Log files generated successfully." << std::endl;
    return 0;
}