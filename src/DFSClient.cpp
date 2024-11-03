#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include "DFSCommon.hpp"
#include "DFSMessage.hpp"

#define COORDINATOR_IP "localhost"
#define COORDINATOR_PORT 4950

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

        send_create_message(file_path);
        if (!wait_for_create_ack())
            return;

        std::cout << "Sending start message to server..." << std::endl;
        //send_start_message(file_path);
        //sleep(1);

        std::cout << "Sending file data to server..." << std::endl;
        std::size_t chunk_size = 2;
        while (file) {
            auto buffer = read_file_chunk(file, chunk_size);
            if (!buffer.empty()) {
                send_chunk_message(buffer.data(), buffer.size());
                wait_for_chunk_ack();
            }
        }

        std::cout << "Sending end message to server..." << std::endl;
        send_end_message();
        wait_for_write_ack();
    }

private:
    tcp::socket socket_;

    void send_create_message(const std::string& file_path) {
        DFSMessage message(CLIENT_CREATE, file_path);
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
        std::cout << "File creation request sent to server." << std::endl;
    }

    bool wait_for_create_ack() {
        boost::asio::streambuf buffer;
        boost::asio::read_until(socket_, buffer, '\n');
        std::cout << "Received acknowledgment from server." << std::endl;
        std::istream is(&buffer);
        std::string data;
        std::getline(is, data);

        std::istringstream iss(data);
        boost::archive::text_iarchive ia(iss);
        DFSMessage message;
        ia >> message;
        if (message.type == CLIENT_CREATE_ACK) {
            std::cout << "File creation successful, server acknowledged." << std::endl;
            return message.success;
        } 
        else {
            std::cerr << "Failed to receive acknowledgment from server." << std::endl;
            return false;
        }
    }

    void send_start_message(const std::string& file_path) {
        DFSMessage message(CLIENT_WRITE_START, file_path);
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void wait_for_chunk_ack() {
        boost::asio::streambuf buffer;
        boost::asio::read_until(socket_, buffer, '\n');
        std::istream is(&buffer);
        std::string data;
        std::getline(is, data);

        std::istringstream iss(data);
        boost::archive::text_iarchive ia(iss);
        DFSMessage message;
        ia >> message;
        if (message.type == CLIENT_WRITE_CHUNK_ACK) {
            std::cout << "Chunk transmission successful, server acknowledged." << std::endl;
        } else {
            std::cerr << "Failed to receive acknowledgment from server." << std::endl;
        }
    }

    void send_chunk_message(const char* data, std::size_t length) {
        std::cout << "Sending chunk of size: " << length << std::endl;
        DFSMessage message(CLIENT_WRITE_CHUNK, std::string(data, length));
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void send_end_message() {
        DFSMessage message(CLIENT_WRITE_END, "");
        std::string serialized_message = serialize_message(message);
        boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    }

    void wait_for_write_ack() {
        boost::asio::streambuf buffer;
        boost::asio::read_until(socket_, buffer, '\n');
        std::istream is(&buffer);
        std::string data;
        std::getline(is, data);

        std::istringstream iss(data);
        boost::archive::text_iarchive ia(iss);
        DFSMessage message;
        ia >> message;
        if (message.type == CLIENT_WRITE_ACK) {
            std::cout << "File transmission successful, server acknowledged." << std::endl;
        } else {
            std::cerr << "Failed to receive acknowledgment from server." << std::endl;
        }
    }
};

int main() {
    try {
        boost::asio::io_context io_context;
        DFSClient client(io_context, COORDINATOR_IP, COORDINATOR_PORT);
        client.send_file("example.txt");
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}