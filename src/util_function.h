#ifndef UTIL_FUNCTION_H
#define UTIL_FUNCTION_H

#include <iostream>
#include <iomanip>
#include <string>
#include <vector>
#include <future>
#include <sstream>
#include <fstream>
#include <boost/asio.hpp>

#define CHUNK_SIZE 1024 * 1024
using boost::asio::ip::tcp;

std::vector<std::string> splitByNewlines(const std::string& response);

void send2Server(tcp::socket socket, tcp::resolver::results_type endpoints, const std::string& request, std::promise<std::vector<std::string>> prom);

#endif