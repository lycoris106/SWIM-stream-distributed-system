#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include "DFSCommon.hpp"
#include "DFSMessage.hpp"

using boost::asio::ip::tcp;

class DFSClient {
public:
    DFSClient(boost::asio::io_context& io_context, const std::string& server_ip, unsigned short server_port)
        : socket_(io_context) {
        tcp::resolver resolver(io_context);
        auto endpoints = resolver.resolve(server_ip, std::to_string(server_port));
        boost::asio::connect(socket_, endpoints);
    }

    void send_file(const std::string& file_path) {
        std::ifstream file(file_path, std::ios::binary);
        if (!file) {
            std::cerr << "Failed to open file: " << file_path << std::endl;
            return;
        }

        send_start_message(file_path);

        std::size_t chunk_size = 1024;
        while (file) {
            auto buffer = read_file_chunk(file, chunk_size);
            if (!buffer.empty()) {
                send_chunk_message(buffer.data(), buffer.size());
            }
        }

        send_end_message();
        wait_for_ack();
    }

private:
    tcp::socket socket_;

    void send_start_message(const std::string& file_path) {
        ClientWriteStartMessage message(file_path);
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void send_chunk_message(const char* data, std::size_t length) {
        ClientWriteChunkMessage message(std::string(data, length));
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void send_end_message() {
        ClientWriteEndMessage message;
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void wait_for_ack() {
        std::vector<char> buffer(1024);
        boost::asio::read(socket_, boost::asio::buffer(buffer));
        std::string data(buffer.data(), buffer.size());
        std::istringstream iss(data);
        boost::archive::text_iarchive ia(iss);
        std::shared_ptr<DFSMessage> message;
        ia >> message;
        if (message->getType() == DFSMessageType::CLIENT_WRITE_ACK) {
            std::cout << "File transmission successful, server acknowledged." << std::endl;
        } else {
            std::cerr << "Failed to receive acknowledgment from server." << std::endl;
        }
    }
};

int main() {
    try {
        boost::asio::io_context io_context;
        DFSClient client(io_context, "127.0.0.1", 12345);  // Example server IP and port
        client.send_file("example.txt");  // Example file path
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}