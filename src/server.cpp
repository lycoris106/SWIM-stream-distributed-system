#include <iostream>
#include <boost/asio.hpp>
#include "util_function.h"

#define LISTEN_PORT 5950

using boost::asio::ip::tcp;

boost::asio::thread_pool thread_pool(4);

bool grep(const std::string& option, const std::string& patterns, const std::string& file, std::string& result) {
    std::string cmd = std::string("/usr/bin/grep") + " " + option + " " + patterns + " " + file;
    std::shared_ptr<FILE> pipe(popen(cmd.c_str(), "r"), pclose);
    if (!pipe)
        return false;
    
    char buf[128];
    while (fgets(buf, 128, pipe.get()))
        result += buf;

    return true;
}

std::string do_request(const std::string& request) {
    std::istringstream iss(request);
    std::string operation;
    iss >> operation;
    if (operation != "grep")
        return "invalid request";

    std::string option, patterns, file;
    iss >> option >> patterns;
    file = iss.str().substr(iss.tellg());
    std::string result;
    if (grep(option, patterns, file, result))
        return result;
    else
        return "server error";
}

void write_chunk(std::shared_ptr<tcp::socket> socket, const std::string& response, size_t bytes_sent) {
    if (bytes_sent >= response.size())
        return;

    size_t to_write = std::min(response.size() - bytes_sent, size_t(CHUNK_SIZE));
    boost::asio::async_write(*socket, boost::asio::buffer(response.data() + bytes_sent, to_write), [socket, response, bytes_sent](const boost::system::error_code& error_code, size_t bytes_written) {
            if (!error_code)
                write_chunk(socket, response, bytes_sent + bytes_written);
            else
                std::cerr << error_code.message() << std::endl;
        });
}

void handle_recv(std::shared_ptr<tcp::socket> socket, std::shared_ptr<boost::asio::streambuf> streambuf) {
    std::istream is(streambuf.get());
    std::string request;
    std::getline(is, request);

    std::promise<std::string> response_promise;
    std::future<std::string> response_future = response_promise.get_future();
    boost::asio::post(thread_pool, [request, &response_promise]() {
        std::string response = do_request(request);
        response_promise.set_value(response);
    });

    std::string response = response_future.get();
    uint32_t length = htonl(response.size());
    boost::asio::async_write(*socket, boost::asio::buffer(&length, sizeof(length)), 
        [socket, response](const boost::system::error_code& error_code, size_t bytes_written) {
            (void)bytes_written;
            if (!error_code)
                write_chunk(socket, response, 0);
            else
                std::cerr << error_code.message() << std::endl;
        });
}

void recv(std::shared_ptr<tcp::socket> socket) {
    std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read(*socket, *streambuf, boost::asio::transfer_at_least(1), [socket, streambuf](const boost::system::error_code& error_code, size_t bytes_transferred) {
        (void)bytes_transferred;
        if (!error_code)
            handle_recv(socket, streambuf);
        else
            std::cerr << error_code.message() << std::endl;
    });
}

void accept(boost::asio::io_context& io_context, tcp::acceptor& acceptor) {
    std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket>(io_context);
    acceptor.async_accept(*socket, [socket, &io_context, &acceptor](const boost::system::error_code& error_code) {
        if (!error_code)
        {
            recv(socket);   // async function

            accept(io_context, acceptor);   // async function
        }
        else
            std::cerr << error_code.message() << std::endl;
    });
}

int main() {
    try
    {
        boost::asio::io_context io_context;
        tcp::acceptor acceptor(io_context, tcp::endpoint(tcp::v4(), LISTEN_PORT));
        accept(io_context, acceptor);

        io_context.run();
    }
    catch(const std::exception& e)
    {
        std::cerr << e.what() << '\n';
    }
}