#include "util_function.h"

#include <iostream>
#include <iomanip>
#include <string>
#include <vector>
#include <future>
#include <sstream>
#include <fstream>
#include <boost/asio.hpp>

std::vector<std::string> splitByNewlines(const std::string& response) {
    std::vector<std::string> lines;
    std::string line;
    std::istringstream stream(response);

    // Read each line and add it to the vector
    while (std::getline(stream, line)) {
        lines.push_back(line);
    }

    return lines;
}

void send2Server(tcp::socket socket, tcp::resolver::results_type endpoints, const std::string& request,
    std::promise<std::vector<std::string>> prom) {
    try {
        boost::asio::connect(socket, endpoints);

        boost::asio::write(socket, boost::asio::buffer(request + "\n"));

        // Read the prefix length
        uint32_t length;
        boost::asio::read(socket, boost::asio::buffer(&length, sizeof(length)));

        // Read the response
        length = ntohl(length);

        std::vector<char> buffer(length);
        std::size_t curr_bytes = 0;
        while (curr_bytes < length)
        {
            boost::system::error_code error_code;
            std::size_t to_read = std::min(length - curr_bytes, std::size_t(CHUNK_SIZE));
            std::size_t read_bytes = boost::asio::read(socket, boost::asio::buffer(&buffer[curr_bytes], to_read), error_code);
            if (error_code)
            {
                std::cerr << error_code.message() << std::endl;
                break;
            }

            curr_bytes += read_bytes;
        }

        std::string response(buffer.begin(), buffer.end());
        // std::cout << response << std::endl;
        prom.set_value(std::vector<std::string> {splitByNewlines(response)});

    } catch (std::exception& e) {
        prom.set_exception(std::make_exception_ptr(std::runtime_error("Error in connection")));
        std::cerr << e.what() << '\n';

    }


}