#include <iostream>
#include <iomanip>
#include <string>
#include <vector>
#include <future>
#include <sstream>
#include <fstream>
#include <boost/asio.hpp>

#include "util_function.h"

#define CHUNK_SIZE 512

using boost::asio::ip::tcp;

// std::vector<std::string> splitByNewlines(const std::string& response) {
//     std::vector<std::string> lines;
//     std::string line;
//     std::istringstream stream(response);

//     // Read each line and add it to the vector
//     while (std::getline(stream, line)) {
//         lines.push_back(line);
//     }

//     return lines;
// }


// void send2Server(tcp::socket socket, tcp::resolver::results_type endpoints, const std::string& request,
//     std::promise<std::vector<std::string>> prom) {
//     try {
//         boost::asio::connect(socket, endpoints);

//         boost::asio::write(socket, boost::asio::buffer(request + "\n"));

//         // Read the prefix length
//         uint32_t length;
//         boost::asio::read(socket, boost::asio::buffer(&length, sizeof(length)));

//         // Read the response
//         length = ntohl(length);

//         std::vector<char> buffer(length);
//         std::size_t curr_bytes = 0;
//         while (curr_bytes < length)
//         {
//             boost::system::error_code error_code;
//             std::size_t to_read = std::min(length - curr_bytes, std::size_t(CHUNK_SIZE));
//             std::size_t read_bytes = boost::asio::read(socket, boost::asio::buffer(&buffer[curr_bytes], to_read), error_code);
//             if (error_code)
//             {
//                 std::cerr << error_code.message() << std::endl;
//                 break;
//             }

//             curr_bytes += read_bytes;
//         }

//         std::string response(buffer.begin(), buffer.end());
//         // std::cout << response << std::endl;
//         prom.set_value(std::vector<std::string> {splitByNewlines(response)});

//     } catch (std::exception& e) {
//         prom.set_exception(std::make_exception_ptr(std::runtime_error("Error in connection")));
//         std::cerr << e.what() << '\n';

//     }


// }

bool verify(std::vector<std::string> result, std::string idx) {
    std::stringstream sstruth;
    sstruth << "./log/machine." << idx << ".truth.log";
    std::string fname = sstruth.str();
    std::ifstream truthFile(fname);
    std::string line;

    // int lineCount = 0;
    if (truthFile.is_open()) {
        for (auto res : result) {

            if (std::getline(truthFile, line)) {
                // size_t pos = res.find(":");
                // if (pos != std::string::npos) {
                //     std::string ress = res.substr(pos + 2);
                //     std::cout << ress << std::endl;
                //     std::cout << line << std::endl;
                //     if (ress != line) {
                //         std::cout << "Incorrect output according to " << fname << std::endl;
                //         return false;
                //     }
                // }
                std::cout << res << std::endl;
                std::cout << line << std::endl;
                if (res != line) {
                    std::cout << "Incorrect output according to " << fname << std::endl;
                    return false;
                }
            } else {
                std::cout << "More lines than expected according to " << fname << std::endl;
                return false;
            }
        }
        if (std::getline(truthFile, line)) {
            std::cout << "Less lines than expected according to " << sstruth.str() << std::endl;
            return false;
        }
        truthFile.close();
    } else {
        std::cerr << "Unable to open truth file!" << std::endl;
        return false;
    }

    return true;
}

int main(int argc, char* argv[]) {
    // argv[1] - # of machines to be tested (02-10)
    // argv[2] - grep option (if not given, use only -n)
    // argv[3] - grep pattern
    (void)argc;

    int nMachine = atoi(argv[1]);
    if (nMachine > 10) {
        std::cerr << "At most 9 machines tested";
        return 1;
    }
    std::string option = "-n";
    std::string patterns;

    std::string port = "4950";
    patterns = argv[2];

    // if (argv[2][0] == '-') {
    //     option = option + " " + argv[2];
    //     patterns = argv[3];
    // } else {
    //     patterns = argv[2];
    // }


    std::vector<std::string> machines;
    for (int i = 1; i <= nMachine; ++i) {
        std::ostringstream oss;
        oss << std::setw(2) << std::setfill('0') << i;
        machines.push_back(oss.str());
    }
    std::vector<std::string> servers;

    // std::string text = "some text";
    // std::string flags = "E";

    std::vector<std::future<std::vector<std::string>>> futures;




    boost::asio::io_context io_context;
    tcp::resolver resolver(io_context);


    try {

        // std::vector<std::string> hosts = {"localhost", "localhost", "localhost"};
        for (std::string& machine : machines) {
            std::stringstream ssfilename, ssserver;
            ssserver << "fa24-cs425-53" << machine << ".cs.illinois.edu";
            servers.push_back(ssserver.str());

            ssfilename << "../log/machine." << machine << ".log";
            std::string filename = ssfilename.str();
            std::string request = std::string("grep") + " " + option + " " + patterns + " " + filename;
            std::cout << request << std::endl;
            tcp::socket socket(io_context);
            tcp::resolver::results_type endpoints = resolver.resolve(servers.back(), port);

            std::promise<std::vector<std::string>> prom;
            futures.push_back(prom.get_future());

            std::thread(send2Server, std::move(socket), endpoints, request, std::move(prom)).detach();

        }

        // wait for all futures to complete
        // for (auto& future : futures) {
        //     future.wait();
        // }

    } catch(const std::exception& e) {
        std::cerr << e.what() << '\n';
    }

    int totalCount = 0, correctCount = 0;
    for (std::size_t i = 0; i < futures.size(); i++) {
        try {
            auto& fut = futures[i];
            std::vector<std::string> result = fut.get();

            if (verify(result, machines[static_cast<int>(i)])) {
                correctCount++;
            }
            std::cout << std::to_string(i+1) << " file(s) checked" << std::endl;
            totalCount++;
        } catch (const std::exception& e) {
            std::cerr << "Error retrieving result: " << e.what() << '\n';
        }
    }

    std::cout << std::to_string(correctCount) << " out of " << std::to_string(totalCount) << " files verified successfully\n";

    return 0;
}