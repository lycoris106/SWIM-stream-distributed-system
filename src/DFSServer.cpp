#include <map>
#include "SWIM_server.hpp"
#include "DFSCommon.hpp"
#include "ClientSession.hpp"
#include "DFSMessage.hpp"

using boost::asio::ip::tcp;

class DFSServer {
public:
    DFSServer(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swim_server):
        io_context_(io_context),
        acceptor_(io_context, tcp::endpoint(tcp::v4(), port)), 
        swim_server_(swim_server), 
        input_stream_(io_context, ::dup(STDIN_FILENO)) {
        swim_server_.registerMemberCallback([this](const std::vector<Member>& members) {
            this->memberCallback(members);
        });

        swim_server_.registerJoinCallback([this](const Member& member) {
            this->joinCallback(member);
        });

        swim_server_.registerFailureCallback([this](const Member& member) {
            this->failureCallback(member);
        });

        Member local_member = swim_server_.get_local_member();
        unsigned int hashed_value = SHA1(local_member.endpoint.address().to_string() + ":" + std::to_string(local_member.endpoint.port()));
        member_map_[hashed_value] = local_member;

        start_accept();
        read_input();
    }

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    SWIM_server& swim_server_;
    std::map<unsigned int, Member> member_map_;
    std::mutex map_mutex_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    std::unordered_map<std::string, FileInfo> file_map_;
    std::mutex file_map_mutex_;

    void start_accept() {
        std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket>(io_context_);
        acceptor_.async_accept(*socket, [this, socket](const boost::system::error_code& ec) {
            if (!ec) {
                std::make_shared<ClientSession>(socket, member_map_, map_mutex_, file_map_, file_map_mutex_)->start();
                // create buffer
                // std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
                // boost::asio::async_read(*socket, *streambuf, boost::asio::transfer_at_least(1), [socket, streambuf](const boost::system::error_code& error_code, size_t bytes_transferred) {
                //     (void)bytes_transferred;
                //     if (!error_code) {
                //         std::istream is(streambuf.get());
                //         std::string request;
                //         std::getline(is, request);
                //         std::cout << "Received data: " << request << std::endl;
                        
                //         // deserialize the message using deserialize_message(data);
                //         DFSMessage msg = deserialize_message(request);
                //         std::cout << "Received data: " << msg.content << std::endl;
                //     }
                //     else
                //         std::cerr << error_code.message() << std::endl;
                // });
            }
            std::cout << "Accepting new connection" << std::endl;
            start_accept();
        });
    }

    void memberCallback(const std::vector<Member>& members) {
        member_map_.clear();
        for (const Member& member : members) {
            unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
            member_map_[hashed_value] = member;
        }
    }

    void joinCallback(const Member& member) {
        unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
        member_map_[hashed_value] = member;
    }

    void failureCallback(const Member& member) {
        unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
        member_map_.erase(hashed_value);
    }

    void read_input() {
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
                else if (line == "list_mem_ids") {
                    for (const auto& [key, value] : member_map_) {
                        std::cout << key << ": " << value.endpoint.address().to_string() << ":" << value.endpoint.port() << " (" << value.timestamp << ")" << std::endl;
                    }
                }
                // Schedule the next read operation
                read_input();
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

        SWIM_server swim_server(io_context, DFS_PORT);
        DFSServer dfsServer(io_context, DFS_PORT, swim_server);

        io_context.run();
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}
