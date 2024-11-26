#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <thread>
#include <memory>
#include <mutex>
#include <thread>

#include "StormMessage.hpp"

using boost::asio::ip::tcp;

#define MASTER_PORT 5550


struct Connection {
    tcp::socket data_socket;    // For sending data TO the server
    tcp::socket result_socket;  // For receiving results FROM the server
    bool ack_received = false;
    bool result_end_received = false;
    std::string server_endpoint;

    Connection(boost::asio::io_context& io_context, std::string ep)
        : data_socket(io_context), 
          result_socket(io_context),
          server_endpoint(ep) {}
};

class StormMaster {
public:
    StormMaster(boost::asio::io_context& io_context, unsigned short port):
        io_context_(io_context),
        acceptor_(io_context, tcp::endpoint(tcp::v4(), port)),
        input_stream_(io_context, ::dup(STDIN_FILENO)) {

        stormServers_ = {
            "127.0.0.1:5551",
            "127.0.0.1:5552",
            "127.0.0.1:5553"
        };

        
        read_input();
    }

    ~StormMaster() {
        io_context_.stop();  // Add this
        if (result_thread.joinable()) {
            result_thread.join();
        }
    }

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    // std::string ack_buffer_;

    std::vector<std::shared_ptr<Connection>> connections_;

    std::vector<std::string> stormServers_;
    std::vector<int> dataPorts_;
    std::vector<int> resultPorts_;

    std::string op1_filename_;
    std::string src_file_name_;
    std::string dst_file_name_;
    std::mutex connections_mutex;

    std::thread result_thread;


    void connect_to_servers() {
        for (const auto& server : stormServers_) {
            auto conn = std::make_shared<Connection>(io_context_, server);
            
            // Parse endpoint string
            size_t colon_pos = server.find(':');
            std::string ip = server.substr(0, colon_pos);
            std::string data_port = server.substr(colon_pos + 1);
            std::string result_port = std::to_string(std::stoi(data_port) + 1000); // Result port is data_port + 1000
            
            // Connect data socket
            tcp::resolver resolver(io_context_);
            auto endpoints = resolver.resolve(ip, data_port);
            boost::asio::connect(conn->data_socket, endpoints);

            // Connect result socket
            auto result_endpoints = resolver.resolve(ip, result_port);
            boost::asio::connect(conn->result_socket, result_endpoints);

            connections_.push_back(conn);
            std::cout << "Connected to StormServer at " << server << std::endl;

            // Start async reading from this connection
            // start_reading_results(conn);
        }

        // Start result thread after all connections are established
        result_thread = std::thread([this]() {
            std::cout << "Result thread started" << std::endl;
            // Start async reads for all connections
            for (auto& conn : connections_) {
                start_reading_results(conn);
            }
            io_context_.run();
        });
    

    }

    void start_reading_results(std::shared_ptr<Connection> conn) {
        auto buffer = std::make_shared<boost::asio::streambuf>();
        
        boost::asio::async_read_until(
            conn->result_socket, *buffer, '\n',
            [this, conn, buffer](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    (void)length;
                    std::istream is(buffer.get());
                    std::string result_line;
                    std::getline(is, result_line);
                    
                    auto message = deserialize_message(result_line);
                    
                    if (message.type == RESULT_END) {
                        std::cout << "Received RESULT_END from " << conn->server_endpoint << std::endl;
                        conn->result_end_received = true;
                        
                        // Check if all servers are done
                        if (std::all_of(connections_.begin(), connections_.end(),
                                      [](const auto& c) { return c->result_end_received; })) {
                            std::cout << "All results received from all servers." << std::endl;
                        }
                    }
                    else if (message.type == RESULT) {
                        std::cout << "Result from " << conn->server_endpoint 
                                << ": key=" << message.key 
                                << ", value=" << message.content << std::endl;

                        // Send ACK for the result
                        StormMessage ack_msg(ACK, "", "Result acknowledged");
                        std::string serialized_ack = serialize_message(ack_msg);
                        boost::asio::write(
                            conn->result_socket,
                            boost::asio::buffer(serialized_ack + "\n")
                        );
                        
                        // Continue reading from this connection
                        start_reading_results(conn);
                    }
                } else if (ec != boost::asio::error::eof) {
                    std::cerr << "Error reading from " << conn->server_endpoint 
                            << ": " << ec.message() << std::endl;
                }
            });
    }


    void send_start_message() {
        StormMessage start_msg(START, "", op1_filename_);
        std::string serialized_msg = serialize_message(start_msg);

        for (auto& conn : connections_) {
            boost::asio::write(conn->data_socket, boost::asio::buffer(serialized_msg + "\n"));
        }
        std::cout << "Start message sent to all servers." << std::endl;
        wait_for_acks();
    }

    void wait_for_acks() {
        for (auto& conn : connections_) {
            auto self = conn;
            auto buffer = std::make_shared<boost::asio::streambuf>();
            boost::asio::async_read_until(conn->data_socket, *buffer, '\n', 
                [this, self, buffer](boost::system::error_code ec, std::size_t length) {
                    (void)length;
                    if (!ec) {

                        std::istream is(buffer.get());
                        std::string message_line;
                        std::getline(is, message_line);
                        auto message = deserialize_message(message_line);

                        if (message.type == ACK) {
                            std::lock_guard<std::mutex> lock(connections_mutex);
                            self->ack_received = true;
                            std::cout << "ACK received from server." << std::endl;
 
                                
                            if (std::all_of(connections_.begin(), connections_.end(),
                                            [](const auto& c) { return c->ack_received; })) {
                                std::cout << "All ACKs received. Starting file transmission." << std::endl;
                                send_file_lines();
                            }

                        }
                    }
                });
        }
    }

    void send_file_lines() {
        std::ifstream infile(src_file_name_);
        if (!infile.is_open()) {
            std::cerr << "Failed to open source file: " << src_file_name_ << std::endl;
            return;
        }

        std::string line;
        int line_num = 0;
        while (std::getline(infile, line)) {
            int server_index = line_num % connections_.size();

            // Create key as "filename:linenumber"
            std::string key = src_file_name_ + ":" + std::to_string(line_num);
            StormMessage line_msg(DATA, key, line);
            std::string serialized_msg = serialize_message(line_msg);

            // tcp::endpoint remote_endpoint = connections_[server_index]->socket.remote_endpoint();
            // std::cout << "Sending to remote server: IP = " << remote_endpoint.address().to_string() << ", Port = " << remote_endpoint.port() << std::endl;

            try {
                boost::asio::write(connections_[server_index]->data_socket,
                                boost::asio::buffer(serialized_msg + "\n"));
                std::cout << "Sent line " << line_num << ": key=" << key << ", value=" << line << " to server " << server_index + 1 << std::endl; 

                // Wait for ACK for this line
                auto buffer = std::make_shared<boost::asio::streambuf>();
                // bool ack_received = false;

                // Use synchronous read to wait for ACK
                boost::system::error_code ec;
                boost::asio::read_until(connections_[server_index]->data_socket, 
                                    *buffer, '\n', ec);    


                if (!ec) {
                    std::istream is(buffer.get());
                    std::string message_line;
                    std::getline(is, message_line);
                    auto message = deserialize_message(message_line);

                    if (message.type == ACK) {
                        std::cout << "ACK received for line " << line_num << std::endl;
                        ++line_num;  // Only increment if ACK received
                    } else {
                        std::cerr << "Unexpected message type received instead of ACK" << std::endl;
                    }

                } else {
                    std::cerr << "Error waiting for ACK: " << ec.message() << std::endl;
                }     



            } catch (const boost::system::system_error& e) {
                std::cerr << "Error sending line to server: " << e.what() << std::endl;
            }
            // std::this_thread::sleep_for(std::chrono::seconds(1));
            
        }
        infile.close();

        send_data_end();
    }

    void send_data_end() {
        // Send DATA_END to all servers and wait for their ACKs
        for (size_t i = 0; i < connections_.size(); ++i) {
            StormMessage end_msg(DATA_END, "", "End of data");
            std::string serialized_end_msg = serialize_message(end_msg);

            try {
                boost::asio::write(connections_[i]->data_socket,
                                boost::asio::buffer(serialized_end_msg + "\n"));
                std::cout << "Sent DATA_END to server " << i + 1 << std::endl;

                // Wait for ACK
                auto buffer = std::make_shared<boost::asio::streambuf>();
                boost::system::error_code ec;
                boost::asio::read_until(connections_[i]->data_socket, 
                                    *buffer, '\n', ec);
                
                if (!ec) {
                    std::istream is(buffer.get());
                    std::string message_line;
                    std::getline(is, message_line);
                    auto message = deserialize_message(message_line);

                    if (message.type == ACK) {
                        std::cout << "ACK received for DATA_END from server " 
                                << i + 1 << std::endl;
                    } else {
                        std::cerr << "Unexpected message type received instead of ACK" 
                                << std::endl;
                    }
                } else {
                    std::cerr << "Error waiting for DATA_END ACK: " 
                            << ec.message() << std::endl;
                }

            } catch (const boost::system::system_error& e) {
                std::cerr << "Error sending DATA_END to server: " 
                        << e.what() << std::endl;
            }
        }

        std::cout << "All input data acknowledged" << std::endl;
    }

    void process_command(const std::string& command) {
        // Parse command and extract parameters
        std::istringstream command_stream(command);
        std::string op1_filename, src_file, dst_file;

        // Expected format: "<op1_filename> <src_file> <dst_file>"
        if (command_stream >> op1_filename >> src_file >> dst_file) {
            // Set private attributes
            op1_filename_ = op1_filename;
            src_file_name_ = src_file;
            dst_file_name_ = dst_file;

            connect_to_servers();
            send_start_message();

        } else {
            std::cerr << "Invalid command format. Expected: <operation> <src_file> <dst_file>" << std::endl;
        }

    }

    void read_input() {
    boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
        [this](const boost::system::error_code& ec, std::size_t length) {
            (void)length;
            if (!ec) {
                std::istream is(&input_buffer_);
                std::string line;
                std::getline(is, line);
                // std::string command = line.substr(0, line.find(" "));
                process_command(line);

                read_input();
            }
            else {
                std::cerr << "Input read failed: " << ec.message() << std::endl;
            }
        });
    }

};



int main() {
    try {
        boost::asio::io_context io_context;
        StormMaster stormMaster(io_context, MASTER_PORT);

        io_context.run();
    } catch (std::exception& e) {
        std::cerr << e.what() << std::endl;
    }

    return 0;
}