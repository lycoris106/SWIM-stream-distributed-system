#include <iostream>
#include <iomanip>
#include <string>
#include <vector>
#include <future>
#include <sstream>
#include <fstream>
#include <boost/asio.hpp>
#include "util_function.h"

#define LISTEN_PORT 5950
#define N 10

using boost::asio::ip::tcp;


int main(int argc, char* argv[]) {
    // argv[1] - grep option (if not given, use -n)
    // argv[2] - grep pattern
    if (argc < 2)
    {
        std::cerr << "Usage: " << argv[0] << " [OPTION]... PATTERNS\n";
        return 1;
    }

    std::string port, option, patterns, file;
    port = std::to_string(LISTEN_PORT);
    if (argv[1][0] == '-') {
        option = argv[1];
        patterns = argv[2];
    }
    else {
        option = "-n";
        patterns = argv[1];
    }


    int nMachine = N;
    std::vector<std::string> machines;
    for (int i = 1; i <= nMachine; ++i) {
        std::ostringstream oss;
        oss << std::setw(2) << std::setfill('0') << i;
        machines.push_back(oss.str());
    }
    std::vector<std::string> servers;

    boost::asio::io_context io_context;
    tcp::resolver resolver(io_context);

    std::vector<std::future<std::vector<std::string>>> futures;
    std::vector<std::thread> threadList;

    auto start = std::chrono::high_resolution_clock::now();

    try {
        for (size_t i = 0; i < machines.size(); i++) {
            std::stringstream ssfilename, ssserver;
            ssserver << "fa24-cs425-53" << machines[i] << ".cs.illinois.edu";
            servers.push_back(ssserver.str());

            // ssfilename << "./log/vm" << i + 1 << ".log";
            ssfilename << "server.log";
            std::string filename = ssfilename.str();
            std::string request = std::string("grep") + " " + option + " " + patterns + " " + filename;

            tcp::socket socket(io_context);
            tcp::resolver::results_type endpoints = resolver.resolve(servers.back(), port);

            std::promise<std::vector<std::string>> prom;
            futures.push_back(prom.get_future());

            threadList.emplace_back(send2Server, std::move(socket), endpoints, request, std::move(prom));
        }
    } catch(const std::exception& e) {
        std::cerr << e.what() << '\n';
    }

    for (auto& t : threadList) {
        t.join();
    }

    std::chrono::duration<double> duration = std::chrono::high_resolution_clock::now() - start;
    std::cout << "Query latency: " << duration.count() << " s" << std::endl;

    int totalLineCount = 0;
    for (size_t i = 0; i < futures.size(); i++) {
        std::ofstream ofs("query_" + std::to_string(i + 1) + ".txt");
        try {
            auto& fut = futures[i];
            std::vector<std::string> result = fut.get();
            size_t lineCount = 0;
            for (const auto& line : result) {
                ofs << line << std::endl;
                ++lineCount;
            }
            totalLineCount += lineCount;
            std::cout << "File query_" << (i + 1) << ".txt has " << lineCount << " lines." << std::endl;
        } catch (const std::exception& e) {
            std::cerr << "Error retrieving result: " << e.what() << '\n';
        }
    }
    std::cout << "Total " << totalLineCount << " lines across all VMs." << std::endl;

    return 0;
}
