#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <memory>
#include <sys/wait.h>

#include "StormMessage.hpp"

using boost::asio::ip::tcp;

class StormServer {
public:
    StormServer(boost::asio::io_context& io_context)
        : io_context_(io_context),
          result_acceptor_(io_context, tcp::endpoint(tcp::v4(), RESULT_PORT)) {
        
        data_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), STAGE1_PORT));
        data_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), STAGE2_PORT));

        accept_data1();
        accept_data2();
        // Accept result connection
        accept_result();

    }

    ~StormServer() {
        io_context_.stop();
        if (stage2_thread.joinable()) {
            stage2_thread.join();
        }
    }

private:
    boost::asio::io_context& io_context_;
    std::vector<tcp::acceptor> data_acceptors_;
    tcp::acceptor result_acceptor_;

    std::shared_ptr<tcp::socket> stage2_data_socket_;
    std::shared_ptr<tcp::socket> result_socket_;
    std::map<int, std::string> op_filenames_;      // stage -> operation filename
    std::ofstream stage2_output_file_;
    std::string output_filename_;
    
    std::thread stage2_thread;


    void accept_data1() {
        auto conn = std::make_shared<tcp::socket>(io_context_);
        data_acceptors_[0].async_accept(*conn, 
            [this, conn](boost::system::error_code ec) {
                if (!ec) {
                    std::cout << "Stage1 data connection from master: " 
                             << conn->remote_endpoint() << std::endl;
                    read_data(1, conn);
                }
                // accept_data1();
            });
    }

    void accept_data2() {
        auto conn = std::make_shared<tcp::socket>(io_context_);
        data_acceptors_[1].async_accept(*conn, 
            [this, conn](boost::system::error_code ec) {
                if (!ec) {
                    std::cout << "Stage2 data connection from master: " 
                             << conn->remote_endpoint() << std::endl;
                    // Pass the connection to the Stage2 thread
                    stage2_data_socket_ = conn;

                    start_stage2_thread();
                }
                accept_data2();
            });
    }

    
    void start_stage2_thread() {
        try {
            stage2_thread = std::thread([this]() {
                std::cout << "Stage2 thread started" << std::endl;
                read_data(2, stage2_data_socket_);
                io_context_.run();
            });
        } catch (const std::exception& e) {
            std::cerr << "Exception starting Stage2 thread: " << e.what() << std::endl;
        }
    }

    void accept_result() {
        auto conn = std::make_shared<tcp::socket>(io_context_);
        result_acceptor_.async_accept(*conn, 
            [this, conn](boost::system::error_code ec) {
                if (!ec) {
                    std::cout << "Stage1 result connection from master: " 
                             << conn->remote_endpoint() << std::endl;
                    result_socket_ = conn;
                }
                // accept_result();
            });
    }


    void read_data(int stage, std::shared_ptr<tcp::socket> conn) {
        auto buffer = std::make_shared<boost::asio::streambuf>();
        boost::asio::async_read_until(*conn, *buffer, '\n',
            [this, conn, stage, buffer](boost::system::error_code ec, std::size_t) {
                if (!ec) {
                    std::istream is(buffer.get());
                    std::string message_line;
                    std::getline(is, message_line);

                    if (!message_line.empty()) {
                        auto message = deserialize_message(message_line);
                        handle_message(stage, conn, message);
                    }

                    read_data(stage, conn);
                }
            });
    }

    void handle_message(int stage, std::shared_ptr<tcp::socket> conn, const StormMessage& message) {
        switch (message.type) {
            case START:
                std::cout << "Received Stage" << stage 
                         << " START command with operation: " 
                         << message.content << std::endl;
                op_filenames_[stage] = message.content;
                if (stage == 2) {
                    output_filename_ = message.key;
                    stage2_output_file_.open(output_filename_, std::ios::app);
                }
                send_ack(conn);
                break;
            case DATA:
                std::cout << "Received Stage" << stage << " DATA: key=" 
                         << message.key << ", value=" << message.content << std::endl;
                run_op(stage, message);
                send_ack(conn);
                break;
            case DATA_END: {
                std::cout << "Received Stage" << stage << " DATA_END signal" << std::endl;
                if (stage == 1) {
                    send_result_end();
                } 
                // else if (stage == 2 && stage2_output_file_.is_open()) {
                    // stage2_output_file_.close();
                // }
                send_ack(conn);
                break;
            }
            default: 
                std::cerr << "Unknown message type received: " << message.type << std::endl;
                break;
        }
    }

    void send_ack(std::shared_ptr<tcp::socket> conn) {
        auto ack_msg = std::make_shared<StormMessage>(ACK, "", "Acknowledged");
        auto serialized_msg = std::make_shared<std::string>(serialize_message(*ack_msg) + "\n");
        
        boost::asio::async_write(
            *conn, 
            boost::asio::buffer(*serialized_msg),
            [serialized_msg](boost::system::error_code ec, std::size_t) {
                if (ec) {
                    std::cerr << "Error sending ACK: " << ec.message() << std::endl;
                }
            }
        );
    }

    void send_result_end() {
        if (result_socket_) {
            StormMessage end_msg(RESULT_END, "", "");
            std::string serialized = serialize_message(end_msg);
            boost::asio::write(*result_socket_, boost::asio::buffer(serialized + "\n"));
            std::cout << "Sent RESULT_END to master" << std::endl;
        }
    }

    void run_op(int stage, const StormMessage& message) {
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

            execl(op_filenames_[stage].c_str(), op_filenames_[stage].c_str(), nullptr);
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

                if (stage == 1) {
                    send_result_to_master(result_line);
                } else if (stage == 2 && stage2_output_file_.is_open()) {
                    stage2_output_file_ << result_line << std::endl;
                }
            }

            free(line);
            fclose(fp);
            close(output_pipe[0]);

            int status;
            waitpid(pid, &status, 0);
        }
    }

    void send_result_to_master(const std::string& result_line) {
        size_t delimiter_pos = result_line.find('|');
        if (delimiter_pos != std::string::npos && result_socket_) {
            std::string key = result_line.substr(0, delimiter_pos);
            std::string value = result_line.substr(delimiter_pos + 1);
            
            StormMessage result_msg(RESULT, key, value);
            std::string serialized_msg = serialize_message(result_msg);
            
            // Send result synchronously
            boost::system::error_code ec;
            boost::asio::write(*result_socket_, 
                            boost::asio::buffer(serialized_msg + "\n"), 
                            ec);
            
            if (!ec) {
                // Wait for ACK synchronously
                auto buffer = std::make_shared<boost::asio::streambuf>();
                boost::asio::read_until(*result_socket_, *buffer, '\n', ec);

                if (!ec) {
                    std::istream is(buffer.get());
                    std::string ack_line;
                    std::getline(is, ack_line);
                    auto ack_msg = deserialize_message(ack_line);

                    if (ack_msg.type != ACK) {
                        std::cerr << "Unexpected message type received instead of ACK" << std::endl;
                    }
                } else {
                    std::cerr << "Error waiting for ACK: " << ec.message() << std::endl;
                }
            } else {
                std::cerr << "Error sending result: " << ec.message() << std::endl;
            }
        }
    }
};


int main() {
    // if (argc != 3) {
    //     std::cerr << "Usage: " << argv[0] 
    //               << " <stage1_data_port> <stage2_data_port>" << std::endl;
    //     return 1;
    // }

    // unsigned short stage1_data_port = static_cast<unsigned short>(std::stoi(argv[1]));
    // unsigned short stage2_data_port = static_cast<unsigned short>(std::stoi(argv[2]));

    try {
        boost::asio::io_context io_context;
        // StormServer server(io_context, stage1_data_port, stage2_data_port);
        StormServer server(io_context);
        io_context.run();
    } catch (std::exception& e) {
        std::cerr << "Server error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}