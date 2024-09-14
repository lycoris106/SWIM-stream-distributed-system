#include <iostream>
#include <iomanip>
#include <string>
#include <vector>
#include <future>
#include <sstream>
#include <fstream>
#include <boost/asio.hpp>

#include "util_function.h"


using boost::asio::ip::tcp;



// void send(tcp::socket& socket, const std::string& request) {
//     boost::asio::write(socket, boost::asio::buffer(request + "\n"));

//     // Read the prefix length
//     uint32_t length;
//     boost::asio::read(socket, boost::asio::buffer(&length, sizeof(length)));

//     // Read the response
//     length = ntohl(length);
//     std::vector<char> buffer(length);
//     std::size_t curr_bytes = 0;
//     while (curr_bytes < length)
//     {
//         boost::system::error_code error_code;
//         std::size_t to_read = std::min(length - curr_bytes, std::size_t(CHUNK_SIZE));
//         std::size_t read_bytes = boost::asio::read(socket, boost::asio::buffer(&buffer[curr_bytes], to_read), error_code);
//         if (error_code)
//         {
//             std::cerr << error_code.message() << std::endl;
//             break;
//         }

//         curr_bytes += read_bytes;
//     }

//     std::string response(buffer.begin(), buffer.end());
//     std::cout << "Response: " << response << std::endl;
// }


int main(int argc, char* argv[]) {
    // argv[1] - grep option (if not given, use only -n)
    // argv[2] - grep pattern

    if (argc < 2)
    {
        std::cerr << "Usage: " << argv[0] << " [OPTION]... PATTERNS\n";
        return 1;
    }

    std::string port, option, patterns, file;
    port = "4950";


    if (argv[1][0] == '-') {
        option = argv[1];
        patterns = argv[2];
    }
    else {
        option = "-cH";
        patterns = argv[1];
    }


    int nMachine = 4;

    std::vector<std::string> machines;
    for (int i = 1; i <= nMachine; ++i) {
        std::ostringstream oss;
        oss << std::setw(2) << std::setfill('0') << i;
        machines.push_back(oss.str());
    }
    std::vector<std::string> servers;

    std::vector<std::future<std::vector<std::string>>> futures;

    boost::asio::io_context io_context;
    tcp::resolver resolver(io_context);

    std::vector<std::thread> threadList;

    // count time
    auto start = std::chrono::high_resolution_clock::now();
    try {

        for (std::string& machine : machines) {
            std::stringstream ssfilename, ssserver;
            ssserver << "fa24-cs425-53" << machine << ".cs.illinois.edu";
            // ssserver << "localhost";
            servers.push_back(ssserver.str());

            ssfilename << "./log/vm" << machine << ".log";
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
    std::chrono::duration<double> elapsed = std::chrono::high_resolution_clock::now() - start;
    std::cout << "Time taken: " << elapsed.count() << "s" << std::endl;

    for (std::size_t i = 0; i < futures.size(); i++) {
        // output results to numbered files
        std::ofstream output("output" + std::to_string(i) + ".txt");
        try {
            auto& fut = futures[i];
            std::vector<std::string> result = fut.get();
            for (auto line : result) {
                // std::cout << line << std::endl;
                output << line << std::endl;
            }
        } catch (const std::exception& e) {
            std::cerr << "Error retrieving result: " << e.what() << '\n';
        }
    }

    return 0;
    // if (argc < 3)
    //     std::cerr << "Usage: client [PORT] [OPTION]... PATTERNS [FILE]...";

    // std::string port, option, patterns, file;
    // port = argv[1];
    // if (argv[2][0] == '-')
    //     option = argv[2];
    // else
    // {
    //     option = "-E";
    //     patterns = argv[2];
    // }
    // for (int i = 3; i < argc; i++)
    // {
    //     if (patterns.empty())
    //         patterns = argv[i];
    //     else
    //         file = argv[i];
    // }

    // try
    // {
    //     boost::asio::io_context io_context;
    //     tcp::resolver resolver(io_context);

    //     std::vector<std::string> hosts = {"localhost", "localhost", "localhost"};
    //     for (std::string& host : hosts)
    //     {
    //         tcp::socket socket(io_context);
    //         tcp::resolver::results_type endpoints = resolver.resolve(host, port);
    //         boost::asio::connect(socket, endpoints);
    //         if (!socket.is_open())
    //         {
    //             std::cerr << "client: failed to connect\n" << std::endl;
    //             return 2;
    //         }

    //         std::string request = std::string("grep") + " " + option + " " + patterns + " " + file;
    //         send(socket, request);
    //     }
    // }
    // catch(const std::exception& e)
    // {
    //     std::cerr << e.what() << '\n';
    // }

}
