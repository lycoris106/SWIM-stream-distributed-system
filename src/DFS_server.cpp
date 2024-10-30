#include <openssl/sha.h>
#include <boost/asio.hpp>
#include <iostream>
#include <string>
#include <map>
#include "SWIM_server.hpp"

using boost::asio::ip::tcp;

unsigned int SHA1(const std::string& ip_address) {
    // Concatenate IP and port
    std::string input = ip_address;
    
    // SHA-1 hash result (160 bits = 20 bytes)
    unsigned char hash[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(input.c_str()), input.size(), hash);

    // Convert the first byte of the SHA-1 hash to an integer and take the 4 least significant bits
    unsigned int truncated_hash = hash[0] & 0x7F;  // Mask the first 4 bits (0x0F)

    return truncated_hash;
}

class DFS_server {
public:
    DFS_server(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swim_server):
        io_context_(io_context), 
        acceptor_(io_context, 
        tcp::endpoint(tcp::v4(), port)), 
        swim_server_(swim_server), 
        input_stream_(io_context, ::dup(STDIN_FILENO)) {
        swim_server_.registerMemberCallback([this](const std::vector<Member>& members) {
            this->member_callback_(members);
        });

        swim_server_.registerJoinCallback([this](const Member& member) {
            this->join_callback_(member);
        });

        swim_server_.registerFailureCallback([this](const Member& member) {
            this->failure_callback_(member);
        });

        start_accept_();
        read_input_();
    }

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    SWIM_server& swim_server_;
    std::map<unsigned int, Member> member_map_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;

    void start_accept_() {
        std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket>(io_context_);
        acceptor_.async_accept(*socket, [this](const boost::system::error_code& error_code) {
            if (!error_code) {
                start_accept_();
            }
        });
    }

    void member_callback_(const std::vector<Member>& members) {
        std::cout << "Received member list callback" << std::endl;
        // list members
        for (const auto& member : members) {
            std::cout << "Member: " << member.endpoint << " (" << member.timestamp << ")" << std::endl;
        }
    }

    void join_callback_(const Member& member) {
        std::cout << "Received join callback from " << member.endpoint << std::endl;
    }

    void failure_callback_(const Member& member) {
        std::cout << "Received failure callback from " << member.endpoint << std::endl;
    }

    void read_input_() {
    boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
        [this](const boost::system::error_code& ec, std::size_t length) {
            (void)length;
            if (!ec) {
                std::istream is(&input_buffer_);
                std::string line;
                std::getline(is, line);
                if (line == "join" || line == "list_self" || line == "list_mem" || line == "list_suspected" ||
                    line == "enable_sus" || line == "disable_sus" || line == "status_sus" || line == "leave") {
                    swim_server_.process_input(line);
                }
                // Schedule the next read operation
                read_input_();
            } else {
                std::cerr << "Input read failed: " << ec.message() << std::endl;
            }
        });
}
};

int main() {
    // std::string ip_address = "192.168.0.1";
    // int port = 8080;

    // unsigned int hashed_value = SHA1(ip_address, port);
    // std::cout << "Consistent hash (within 2^4): " << hashed_value << std::endl;

    try {
        boost::asio::io_context io_context;

        SWIM_server swim_server(io_context, 3950);
        DFS_server dfs_server(io_context, 3950, swim_server);

        io_context.run();
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}
