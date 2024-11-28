#include <boost/asio.hpp>
#include <iostream>
#include <fstream>
#include <vector>
#include <string>
#include <thread>
#include <memory>
#include <mutex>
#include <thread>
#include <sys/wait.h>

#include "StormMessage.hpp"
#include "StormMaster.hpp"

using boost::asio::ip::tcp;


StormMaster::StormMaster(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swim_server):
    io_context_(io_context),
    acceptor_(io_context, tcp::endpoint(tcp::v4(), port)),
    input_stream_(io_context, ::dup(STDIN_FILENO)),
    swim_server_(swim_server) {

    // swim_server_.registerMemberCallback([this](const std::vector<Member>& members) {
    //     this->memberCallback(members);
    // });
    // swim_server_.registerJoinCallback([this](const Member& member) {
    //     this->joinCallback(member);
    // });
    // swim_server_.registerFailureCallback([this](const Member& member) {
    //     this->failureCallback(member);
    // });

    
    // read_input();
}

StormMaster::~StormMaster() {
    io_context_.stop(); 
    if (result_thread.joinable()) {
        result_thread.join();
    }
}



void StormMaster::memberCallback(const std::vector<Member>& members) {
    member_map_.clear();
    for (const Member& member : members) {
        std::string ip_port = member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port());
        member_map_[ip_port] = member;
    }
}

void StormMaster::joinCallback(const Member& member) {
    std::string ip_port = member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port());
    member_map_[ip_port] = member;
}

void StormMaster::failureCallback(const Member& member) {
    // TODO
    std::string ip_port = member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port());
    member_map_.erase(ip_port);
}

void StormMaster::select_servers() {
    // TODO
    if (num_tasks_ == 3) {
        stormServers_ = {
            "172.22.158.177",
            "172.22.94.177",
            "172.22.156.178",
            "172.22.158.177",
            "172.22.94.177",
            "172.22.156.178"
        };
    } else if (num_tasks_ == 2) {
        stormServers_ = {
            "172.22.158.177",
            "172.22.94.177",
            "172.22.156.178",
            "172.22.94.177",
        };
    }
}

void StormMaster::connect_to_servers() {
    size_t total_servers = num_tasks_ * 2;
    size_t stage1_count = num_tasks_;

    // Connect to all servers
    for (size_t i = 0; i < total_servers; i++) {
        const auto& server = stormServers_[i];
        // auto conn = std::make_shared<Connection>(io_context_, server+':'+ std::to_string(STAGE1_PORT));
        std::shared_ptr<Connection> conn;
        std::string data_port;
        if (i < stage1_count) {
            data_port = std::to_string(STAGE1_PORT);
            conn = std::make_shared<Connection>(io_context_, server + ':' + data_port);
        } else {
            data_port = std::to_string(STAGE2_PORT);
            conn = std::make_shared<Connection>(io_context_, server + ':' + data_port);
        }
        // Parse endpoint string
        // std::string data_port = (i < stage1_count) ? std::to_string(STAGE1_PORT) : std::to_string(STAGE2_PORT);

        
        try {
            tcp::resolver resolver(io_context_);
            auto endpoints = resolver.resolve(server, data_port);
            boost::asio::connect(conn->data_socket, endpoints);

            if (i < stage1_count) {
                // Connection for stage1 contains an additional result socket
                auto result_endpoints = resolver.resolve(server, std::to_string(RESULT_PORT));
                boost::asio::connect(conn->result_socket, result_endpoints);
                stage1_connections_.push_back(conn);
                std::cout << "Connected to Stage1 server at " << server << std::endl;
            } else {
                stage2_connections_.push_back(conn);
                std::cout << "Connected to Stage2 server at " << server << std::endl;
            }
        } catch (const boost::system::system_error& e) {
            std::cerr << "Error connecting to server " << server << " on port " 
                    << data_port << ": " << e.what() << std::endl;
        }
    }

    // Start result thread for stage1 servers
    result_thread = std::thread([this]() {
        std::cout << "Result thread started" << std::endl;
        for (auto& conn : stage1_connections_) {
            start_reading_results(conn);
        }
        io_context_.run();
    });


}

void StormMaster::start_reading_results(std::shared_ptr<Connection> conn) {
    auto buffer = std::make_shared<boost::asio::streambuf>();
    
    boost::asio::async_read_until(
        conn->result_socket, *buffer, '\n',
        [this, conn, buffer](boost::system::error_code ec, std::size_t length) {
            if (!ec) {
                (void)length;
                std::istream is(buffer.get());
                std::string result_line;
                std::getline(is, result_line);
                
                auto message = deserialize_storm_msg(result_line);
                
                if (message.type == RESULT_END) {
                    std::cout << "Received RESULT_END from " << conn->server_endpoint << std::endl;
                    conn->result_end_received = true;
                    
                    // Check if all servers are done
                    if (std::all_of(stage1_connections_.begin(), stage1_connections_.end(),
                                    [](const auto& c) { return c->result_end_received; })) {
                        std::cout << "All results received from all servers." << std::endl;
                    }
                }
                else if (message.type == RESULT) {
                    std::cout << "Result from " << conn->server_endpoint 
                            << ": key=" << message.key 
                            << ", value=" << message.content << std::endl;

                    // Forward to stage2
                    size_t target_idx = std::hash<std::string>{}(message.key) % stage2_connections_.size();
                    auto& target_conn = stage2_connections_[target_idx];

                    std::cout << "Forwarding data: " << message.content << " to server: " << target_idx << std::endl;
                    

                    // Create new DATA message from RESULT
                    StormMessage data_msg(DATA, message.key, message.content);
                    std::string serialized_data = serialize_storm_msg(data_msg);

                    // Create shared copies for async operations
                    auto data = std::make_shared<std::string>(serialized_data + "\n");

                    // Read stage2 ACK asynchronously
                    auto stage2_buffer = std::make_shared<boost::asio::streambuf>();
                    
                    boost::asio::async_write(
                        target_conn->data_socket,
                        boost::asio::buffer(*data),
                        [this, conn, target_conn, stage2_buffer](boost::system::error_code ec, std::size_t) {
                            if (!ec) {
                                handle_stage2_response(target_conn->data_socket, stage2_buffer, conn);
                            }
                        }
                    );
                }
            } else if (ec != boost::asio::error::eof) {
                std::cerr << "Error reading from " << conn->server_endpoint 
                        << ": " << ec.message() << std::endl;
            }
        });
}

void StormMaster::handle_stage2_response(
    tcp::socket& data_socket,
    std::shared_ptr<boost::asio::streambuf> stage2_buffer,
    std::shared_ptr<Connection> conn) {
    
    boost::asio::async_read_until(
        data_socket,
        *stage2_buffer,
        '\n',
        [this, stage2_buffer, conn](boost::system::error_code ec, std::size_t) {
            if (ec) {
                std::cerr << "Error during async_read_until: " << ec.message() << std::endl;
                return;
            }

            std::istream is(stage2_buffer.get());
            std::string ack_line;
            std::getline(is, ack_line);

            try {
                auto ack_msg = deserialize_storm_msg(ack_line);
                if (ack_msg.type == STORM_ACK) {
                    std::cout << "Received ACK from stage2 server" << std::endl;

                    // Send ACK to stage1
                    StormMessage stage1_ack_msg(STORM_ACK, "", "Result forwarded");
                    auto ack_data = std::make_shared<std::string>(
                        serialize_storm_msg(stage1_ack_msg) + "\n");

                    boost::asio::async_write(
                        conn->result_socket,
                        boost::asio::buffer(*ack_data),
                        [this, conn, ack_data](boost::system::error_code ec, std::size_t) {
                            if (ec) {
                                std::cerr << "Error during stage1 ACK async_write: " 
                                        << ec.message() << std::endl;
                                return;
                            }
                            start_reading_results(conn);
                        }
                    );
                }
            } catch (const std::exception& e) {
                std::cerr << "Deserialization error: " << e.what() << std::endl;
            }
        }
    );
}


void StormMaster::send_start_message() {
    // Send START to stage1 servers
    StormMessage stage1_msg(START, "stage1", op1_filename_);
    std::string serialized_stage1 = serialize_storm_msg(stage1_msg);
    for (auto& conn : stage1_connections_) {
        boost::asio::write(conn->data_socket, boost::asio::buffer(serialized_stage1 + "\n"));
    }

    // Send START to stage2 servers
    StormMessage stage2_msg(START, dst_file_name_, op2_filename_);
    std::string serialized_stage2 = serialize_storm_msg(stage2_msg);
    for (auto& conn : stage2_connections_) {
        boost::asio::write(conn->data_socket, boost::asio::buffer(serialized_stage2 + "\n"));
    }

    std::cout << "Start messages sent to all servers." << std::endl;
    wait_for_acks();
}

void StormMaster::wait_for_acks() {
    connections_.clear();  // Clear combined list
    connections_.insert(connections_.end(), stage1_connections_.begin(), stage1_connections_.end());
    connections_.insert(connections_.end(), stage2_connections_.begin(), stage2_connections_.end());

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
                    auto message = deserialize_storm_msg(message_line);

                    if (message.type == STORM_ACK) {
                        std::lock_guard<std::mutex> lock(connections_mutex);
                        self->ack_received = true;
                        std::cout << "ACK received from server." << std::endl;

                            
                        if (std::all_of(connections_.begin(), connections_.end(),
                                        [](const auto& c) { return c->ack_received; })) {
                            std::cout << "All ACKs received. Starting file transmission." << std::endl;

                            std::thread file_processing_thread(std::bind(&StormMaster::process_file, this));
                            file_processing_thread.join();
                        }

                    }
                }
            });
    }
}

// void StormMaster::process_file() {
//     std::string local_filename = src_file_name_ + ".local";
    
//     int stdin_pipe[2];   // For sending commands to child
//     int stdout_pipe[2];  // For reading child's output
    
//     if (pipe(stdin_pipe) == -1 || pipe(stdout_pipe) == -1) {
//         std::cerr << "Pipe creation failed" << std::endl;
//         return;
//     }

//     pid_t pid = fork();
//     if (pid == 0) {  // Child process
//         close(stdin_pipe[1]);   // Close write end of stdin pipe
//         close(stdout_pipe[0]);  // Close read end of stdout pipe
        
//         // Redirect stdin to read from pipe
//         dup2(stdin_pipe[0], STDIN_FILENO);
//         close(stdin_pipe[0]);

//         // Redirect stdout to write to pipe
//         dup2(stdout_pipe[1], STDOUT_FILENO);
//         close(stdout_pipe[1]);

//         execl("./DFSClient", "DFSClient", nullptr);
//         std::cerr << "Failed to execute DFS client" << std::endl;
//         exit(1);
//     } 
//     else if (pid > 0) {  // Parent process
//         close(stdin_pipe[0]);   // Close read end of stdin pipe
//         close(stdout_pipe[1]);  // Close write end of stdout pipe

//         // Write the "get" command to DFSClient's stdin
//         std::string dfs_command = "get " + src_file_name_ + " " + local_filename + "\n";
//         write(stdin_pipe[1], dfs_command.c_str(), dfs_command.length());

//         // Read output from child
//         char buffer[1024];
//         ssize_t bytes_read;
//         while ((bytes_read = read(stdout_pipe[0], buffer, sizeof(buffer)-1)) > 0) {
//             buffer[bytes_read] = '\0';
//             std::cout << "DFSClient output: " << buffer;
//             if (std::string(buffer).find("FETCHDONE") != std::string::npos) {
//                 break;
//             }
//         }
        
//         // Write exit command
//         std::string exit_command = "exit\n";
//         write(stdin_pipe[1], exit_command.c_str(), exit_command.length());
        
//         close(stdin_pipe[1]);
//         close(stdout_pipe[0]);

//         // Wait for child to complete
//         int status;
//         waitpid(pid, &status, 0);
        
//         if (true) {
//             std::ifstream infile(local_filename);
//             if (!infile.is_open()) {
//                 std::cerr << "Failed to open local file: " << local_filename << std::endl;
//                 return;
//             }

//             send_file_lines(infile);
            
//             infile.close();
//             std::remove(local_filename.c_str());
//         } else {
//             std::cerr << "DFSClient failed with status " << WEXITSTATUS(status) << std::endl;
//         }
//     } else {
//         std::cerr << "Fork failed" << std::endl;
//         close(stdin_pipe[0]);
//         close(stdin_pipe[1]);
//         close(stdout_pipe[0]);
//         close(stdout_pipe[1]);
//     }
// }

void StormMaster::process_file() {
    std::string local_filename = src_file_name_ + ".local";
    
    pid_t pid = fork();
    if (pid == 0) {  // Child process
        // Close all inherited file descriptors except standard ones
        for (int fd = 3; fd < 1024; fd++) {
            close(fd);
        }
        
        // Execute DFSClient with command line arguments
        execl("./DFSClient", "DFSClient", "get", 
              src_file_name_.c_str(), local_filename.c_str(), nullptr);
        std::cerr << "Failed to execute DFS client" << std::endl;
        exit(1);
    } 
    else if (pid > 0) {  // Parent process
        int status;
        waitpid(pid, &status, 0);
        
        if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
            std::ifstream infile(local_filename);
            if (!infile.is_open()) {
                std::cerr << "Failed to open local file: " << local_filename << std::endl;
                return;
            }

            send_file_lines(infile);
            
            infile.close();
            std::remove(local_filename.c_str());
        } else {
            std::cerr << "DFSClient failed with status " << WEXITSTATUS(status) << std::endl;
        }
    } else {
        std::cerr << "Fork failed" << std::endl;
    }
}



void StormMaster::send_file_lines(std::ifstream& infile) {

    std::string line;
    int line_num = 0;
    while (std::getline(infile, line)) {
        std::string key = src_file_name_ + ":" + std::to_string(line_num);
        size_t key_hash = std::hash<std::string>{}(key);
        int server_index = key_hash % stage1_connections_.size();

        // Create key as "filename:linenumber"

        StormMessage line_msg(DATA, key, line);
        std::string serialized_msg = serialize_storm_msg(line_msg);


        try {
            boost::asio::write(stage1_connections_[server_index]->data_socket,
                            boost::asio::buffer(serialized_msg + "\n"));
            std::cout << "Sent line " << line_num << ": key=" << key << ", value=" << line << " to server " << server_index + 1 << std::endl; 

            // Wait for ACK for this line
            auto buffer = std::make_shared<boost::asio::streambuf>();
            // bool ack_received = false;

            // Use synchronous read to wait for ACK
            boost::system::error_code ec;
            boost::asio::read_until(stage1_connections_[server_index]->data_socket, 
                                *buffer, '\n', ec);    


            if (!ec) {
                std::istream is(buffer.get());
                std::string message_line;
                std::getline(is, message_line);
                auto message = deserialize_storm_msg(message_line);

                if (message.type == STORM_ACK) {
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

void StormMaster::send_data_end() {
    // Send DATA_END to all servers and wait for their ACKs
    for (size_t i = 0; i < stage1_connections_.size(); ++i) {
        StormMessage end_msg(DATA_END, "", "End of data");
        std::string serialized_end_msg = serialize_storm_msg(end_msg);

        try {
            boost::asio::write(stage1_connections_[i]->data_socket,
                            boost::asio::buffer(serialized_end_msg + "\n"));
            std::cout << "Sent DATA_END to server " << i + 1 << std::endl;

            // Wait for ACK
            auto buffer = std::make_shared<boost::asio::streambuf>();
            boost::system::error_code ec;
            boost::asio::read_until(stage1_connections_[i]->data_socket, 
                                *buffer, '\n', ec);
            
            if (!ec) {
                std::istream is(buffer.get());
                std::string message_line;
                std::getline(is, message_line);
                auto message = deserialize_storm_msg(message_line);

                if (message.type == STORM_ACK) {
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

void StormMaster::process_command(const std::string& command) {
    // Parse command and extract parameters
    std::istringstream command_stream(command);
    std::string storm, op1, op2, src_file, dst_file, num_tasks;


    if (command_stream >> storm >> op1 >> op2 >> src_file >> dst_file >> num_tasks) {
        op1_filename_ = op1;
        op2_filename_ = op2;
        src_file_name_ = src_file;
        dst_file_name_ = dst_file;
        num_tasks_ = std::stoi(num_tasks);

        select_servers();
        connect_to_servers();
        send_start_message();
    } else {
        std::cerr << "Invalid command format. Expected: <op1> <op2> <src_file> <dst_file>" << std::endl;
    }

}


// void StormMaster::read_input() {
// boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
//     [this](const boost::system::error_code& ec, std::size_t length) {
//         (void)length;
//         if (!ec) {
//             std::istream is(&input_buffer_);
//             std::string line;
//             std::getline(is, line);
//             // std::string command = line.substr(0, line.find(" "));
//             process_command(line);

//             read_input();
//         }
//         else {
//             std::cerr << "Input read failed: " << ec.message() << std::endl;
//         }
//     });
// }





// int main() {
//     try {
//         boost::asio::io_context io_context;
//         SWIM_server swim_server(io_context, DFS_PORT);
//         StormMaster stormMaster(io_context, MASTER_PORT, swim_server);

//         io_context.run();
//     } catch (std::exception& e) {
//         std::cerr << e.what() << std::endl;
//     }

//     return 0;
// }