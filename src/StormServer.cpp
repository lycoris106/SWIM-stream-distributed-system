#include <boost/asio.hpp>
#include <iostream>
#include <memory>
#include <sys/wait.h>

#include "StormMessage.hpp"

using boost::asio::ip::tcp;

class StormServer {
public:
    StormServer(boost::asio::io_context& io_context, 
                unsigned short data_port,
                unsigned short result_port)
        : io_context_(io_context),
          data_acceptor_(io_context, tcp::endpoint(tcp::v4(), data_port)),
          result_acceptor_(io_context, tcp::endpoint(tcp::v4(), result_port)) {
        
        accept_data_connection();
        accept_result_connection();
    }

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor data_acceptor_;
    tcp::acceptor result_acceptor_;
    std::shared_ptr<tcp::socket> result_socket_;  // Store result connection
    std::string op1_filename_;

    void accept_data_connection() {
        auto conn = std::make_shared<tcp::socket>(io_context_);
        data_acceptor_.async_accept(*conn, [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Data connection from master: " << conn->remote_endpoint() << std::endl;
                read_message(conn);
            } else {
                std::cerr << "Error accepting data connection: " << ec.message() << std::endl;
            }
            accept_data_connection();
        });
    }

    void accept_result_connection() {
        auto conn = std::make_shared<tcp::socket>(io_context_);
        result_acceptor_.async_accept(*conn, [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Result connection from master: " << conn->remote_endpoint() << std::endl;
                result_socket_ = conn;  // Store result connection
            } else {
                std::cerr << "Error accepting result connection: " << ec.message() << std::endl;
            }
            accept_result_connection();
        });
    }


    void read_message(std::shared_ptr<tcp::socket> conn) {
        auto buffer = std::make_shared<boost::asio::streambuf>();
        boost::asio::async_read_until(*conn, *buffer, '\n',
            [this, conn, buffer](boost::system::error_code ec, std::size_t length) {
                (void)length;
                if (!ec) {
                    std::istream is(buffer.get());
                    std::string message_line;
                    std::getline(is, message_line);

                    if (!message_line.empty()) {
                        auto message = deserialize_message(message_line);
                        handle_message(conn, message);
                    }

                    read_message(conn);
                } else if (ec != boost::asio::error::eof) {
                    std::cerr << "Error reading data: " << ec.message() << std::endl;
                }
            });
    }

    void handle_message(std::shared_ptr<tcp::socket> conn, const StormMessage& message) {
        switch (message.type) {
            case START:
                std::cout << "Received START command with operation: " << message.content << std::endl;
                op1_filename_ = message.content;
                send_ack(conn);
                break;
            case DATA:
                std::cout << "Received DATA: key=" << message.key 
                        << ", value=" << message.content << std::endl;
                run_op1(message);
                send_ack(conn);
                break;
            case DATA_END: {
                std::cout << "Received DATA_END signal" << std::endl;
                send_ack(conn);
                // Send RESULT_END through result socket
                send_result_end();
                break;
            }
            default: 
                std::cerr << "Unknown message type received." << std::endl;
                break;
        }
    }

    void send_ack(std::shared_ptr<tcp::socket> conn) {
        StormMessage ack_msg(ACK, "", "Acknowledged");
        std::string serialized_msg = serialize_message(ack_msg);
        boost::asio::async_write(*conn, boost::asio::buffer(serialized_msg + "\n"),
            [](boost::system::error_code ec, std::size_t length) {
                (void)length;
                if (!ec) {
                    std::cout << "Sent ACK to master." << std::endl;
                } else {
                    std::cerr << "Error sending ACK: " << ec.message() << std::endl;
                }
            });
    }

    void send_result_end() {
        if (result_socket_) {
            StormMessage end_msg(RESULT_END, "", "");
            std::string serialized = serialize_message(end_msg);
            boost::asio::write(*result_socket_, boost::asio::buffer(serialized + "\n"));
            std::cout << "Sent RESULT_END to master" << std::endl;
        }
    }

    void run_op1(const StormMessage& message) {
        // Create pipes for op1
        int input_pipe[2];
        int output_pipe[2];
        
        if (pipe(input_pipe) == -1 || pipe(output_pipe) == -1) {
            std::cerr << "Pipe creation failed" << std::endl;
            return;
        }

        pid_t pid = fork();
        if (pid == -1) {
            std::cerr << "Fork failed" << std::endl;
            return;
        }

        if (pid == 0) {  // Child process
            close(input_pipe[1]);
            close(output_pipe[0]);

            dup2(input_pipe[0], STDIN_FILENO);
            close(input_pipe[0]);

            dup2(output_pipe[1], STDOUT_FILENO);
            close(output_pipe[1]);

            execl(op1_filename_.c_str(), op1_filename_.c_str(), nullptr);
            std::cerr << "Exec failed" << std::endl;
            exit(1);

        } else {  // Parent process
            close(input_pipe[0]);
            close(output_pipe[1]);

            // Write input
            std::string input = message.key + "|" + message.content + "\n";
            write(input_pipe[1], input.c_str(), input.length());
            close(input_pipe[1]);

            // Read results
            FILE* fp = fdopen(output_pipe[0], "r");
            char* line = nullptr;
            size_t len = 0;
            ssize_t read;

            while ((read = getline(&line, &len, fp)) != -1) {
                std::string result_line(line, read);
                if (!result_line.empty() && result_line.back() == '\n') {
                    result_line.pop_back();
                }
                
                // Parse key|value from the operation output
                size_t delimiter_pos = result_line.find('|');
                if (delimiter_pos != std::string::npos && result_socket_) {
                    std::string key = result_line.substr(0, delimiter_pos);
                    std::string value = result_line.substr(delimiter_pos + 1);
                    
                    StormMessage result_msg(RESULT, key, value);
                    std::string serialized_msg = serialize_message(result_msg);
                    boost::asio::write(*result_socket_, boost::asio::buffer(serialized_msg + "\n"));
                    
                    std::cout << "Sent result: key=" << key << ", value=" << value << std::endl;

                    // Wait for ACK
                    auto buffer = std::make_shared<boost::asio::streambuf>();
                    boost::system::error_code ec;
                    boost::asio::read_until(*result_socket_, *buffer, '\n', ec);

                    if (!ec) {
                        std::istream is(buffer.get());
                        std::string ack_line;
                        std::getline(is, ack_line);
                        auto ack_msg = deserialize_message(ack_line);

                        if (ack_msg.type != ACK) {
                            std::cerr << "Unexpected message type received instead of ACK" << std::endl;
                        } else {
                            std::cout << "Received ACK for result" << std::endl;
                        }
                    } else {
                        std::cerr << "Error waiting for result ACK: " << ec.message() << std::endl;
                    }
                } else {
                    std::cerr << "Invalid result format or no result connection: " << result_line << std::endl;
                }
            }

            free(line);
            fclose(fp);
            close(output_pipe[0]);

            int status;
            waitpid(pid, &status, 0);
        }
    }
};


int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <data_port>" << std::endl;
        return 1;
    }

    unsigned short data_port = static_cast<unsigned short>(std::stoi(argv[1]));
    unsigned short result_port = data_port + 1000;  // Result port is data_port + 1000

    try {
        boost::asio::io_context io_context;
        StormServer server(io_context, data_port, result_port);
        io_context.run();
    } catch (std::exception& e) {
        std::cerr << "Server error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}