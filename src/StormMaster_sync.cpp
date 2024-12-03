#include <boost/asio.hpp>
#include <boost/process.hpp>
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
namespace bp = boost::process;

std::string exec_process(const std::string& command, const std::string& input) {
    std::array<char, 128> buffer;
    std::string result;

    // Open a pipe to the process
    FILE* pipe = popen(command.c_str(), "w+");
    if (!pipe) {
        throw std::runtime_error("popen() failed!");
    }

    // Write input to the process
    fwrite(input.c_str(), sizeof(char), input.size(), pipe);
    fflush(pipe); // Ensure the input is sent to the process

    // Read the output from the process
    while (fgets(buffer.data(), buffer.size(), pipe) != nullptr) {
        result += buffer.data();
    }

    // Close the pipe
    int returnCode = pclose(pipe);
    if (returnCode != 0) {
        throw std::runtime_error("Process returned non-zero exit code");
    }

    return result;
}

void execute_async_process(boost::asio::io_context& io_context, const std::string& command, const std::vector<std::string>& args, std::function<void(int)> on_finish_callback) {
    // Start the external process
    auto process = std::make_shared<bp::child>(
        command, 
        bp::args(args),
        bp::std_out > bp::null, // No output redirection
        bp::std_err > bp::null, // No error redirection
        io_context
    );

    // Check for process completion asynchronously
    boost::asio::post(io_context, [process, on_finish_callback]() {
        process->wait();
        int exit_code = process->exit_code();
        std::cout << "Process exited with code " << exit_code << std::endl;
        if (on_finish_callback) {
            on_finish_callback(exit_code);
        }
    });
}

StormMaster::StormMaster(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swimServer):
    io_context_(io_context),
    acceptor_(io_context, tcp::endpoint(tcp::v4(), port)),
    input_stream_(io_context, ::dup(STDIN_FILENO)) {
    swimServer.registerMemberCallback([this](const std::vector<Member>& members) {
        this->memberCallback(members);
    });
    swimServer.registerJoinCallback([this](const Member& member) {
        this->joinCallback(member);
    });
    swimServer.registerFailureCallback([this](const Member& member) {
        this->failureCallback(member);
    });
    local_member_ = swimServer.get_local_member();
    dfs_client_ = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
}

StormMaster::~StormMaster() {
    io_context_.stop(); 
    if (result_thread_.joinable()) {
        result_thread_.join();
    }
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

        init_stream_processing();
        select_servers();
        connect_to_servers();
        send_start_message();
    } else {
        std::cerr << "Invalid command format. Expected: <op1> <op2> <src_file> <dst_file>" << std::endl;
    }

}

void StormMaster::memberCallback(const std::vector<Member>& members) {
    std::lock_guard<std::mutex> lock(member_state__mutex_);
    member_state_.clear();
    for (const auto& member : members) {
        member_state_.push_back({member, 0});
    }
}

void StormMaster::joinCallback(const Member& member) {
    std::lock_guard<std::mutex> lock(member_state__mutex_);
    auto it = std::find_if(member_state_.begin(), member_state_.end(),
        [&member](const auto& m) { return m.first.endpoint == member.endpoint; });
    if (it == member_state_.end()) {
        member_state_.push_back({member, 0});
    }
}

void StormMaster::failureCallback(const Member& member) {
    std::lock_guard<std::mutex> lock(member_state__mutex_);
    member_state_.erase(std::remove_if(member_state_.begin(), member_state_.end(),
        [&member](const auto& m) { return m.first.endpoint == member.endpoint; }),
        member_state_.end());
}

Member StormMaster::find_available_worker(int stage) {
    std::lock_guard<std::mutex> lock(member_state__mutex_);
    for (auto& member : member_state_) {
        if (member.first.endpoint != local_member_.endpoint && member.second == 0) {
            member.second = stage;
            return member.first;
        }
    }
    for (auto& member : member_state_) {
        if (member.first.endpoint != local_member_.endpoint && member.second != stage && member.second != 3) {
            member.second += stage;
            return member.first;
        }
    }
    return Member();
}

void StormMaster::init_stream_processing() {
    for (auto& member : member_state_) {
        member.second = 0;
    }

    {
        std::lock_guard<std::mutex> lock(stage1_tuple_id_mutex_);
        stage1_tuple_id_ = 0;
    }
    {
        std::lock_guard<std::mutex> lock(stage2_tuple_id_mutex_);
        stage2_tuple_id_ = 0;
    }

    // std::thread dfs_client_thread1(std::bind(&StormMaster::create_storm_log_file, this, 1));
    // dfs_client_thread1.detach();
    // std::thread dfs_client_thread2(std::bind(&StormMaster::create_storm_log_file, this, 2));
    // dfs_client_thread2.detach();
    // Use exec_process to execute DFSClientMain to create storm log files
    //exec_process("./DFSClientMain create " + dst_file_name_ + ".1.stormlog", "");
    create_storm_log_file(1);
    create_storm_log_file(2);

    std::string local_filename = src_file_name_ + ".local";
    dfs_client_->read_file(src_file_name_, local_filename);

    // stage1_connections_.resize(num_tasks_, nullptr);
    // stage2_connections_.resize(num_tasks_, nullptr);
    // for (int i = 0; i < num_tasks_; i++)
    //     while (!schedule_task(1, i));
    // for (int i = 0; i < num_tasks_; i++)
    //     while (!schedule_task(2, i));
 
    // std::thread file_processing_thread(std::bind(&StormMaster::process_file, this));
    // file_processing_thread.join();
}

void StormMaster::create_storm_log_file(int stage) {
    std::string storm_log_filename = dst_file_name_ + "." + std::to_string(stage) + ".stormlog";
    dfs_client_->create_file(STORM_START_FILE, storm_log_filename);
}

bool StormMaster::schedule_task(int stage, int index) {
    Member server = find_available_worker(stage);
    std::cout << "Selected server: " << server.endpoint << std::endl;

    if (!connect_to_worker(server, stage, index)) {
        std::cerr << "Error connecting to server " << server.endpoint << std::endl;
        return false;
    }
    send_start_message(stage == 1 ? stage1_connections_[index] : stage2_connections_[index], stage);
    return true;
}

bool StormMaster::connect_to_worker(const Member& member, int stage, int index) {
    std::string worker = member.endpoint.address().to_string();
    std::string data_port = (stage == 1) ? std::to_string(WORKER_STAGE1_PORT) : std::to_string(WORKER_STAGE2_PORT);
    std::string result_port = std::to_string(WORKER_RESULT_PORT);

    std::shared_ptr<Connection> conn;
    if (stage == 1) {
        conn = std::make_shared<Connection>(io_context_, worker + ':' + data_port);
    } else {
        conn = std::make_shared<Connection>(io_context_, worker + ':' + data_port);
    }

    try {
        tcp::resolver resolver(io_context_);
        auto endpoints = resolver.resolve(worker, data_port);
        boost::asio::connect(conn->data_socket, endpoints);

        if (stage == 1) {
            auto result_endpoints = resolver.resolve(worker, result_port);
            boost::asio::connect(conn->result_socket, result_endpoints);
        }

        if (stage == 1) {
            std::lock_guard<std::mutex> lock(stage1_connections_mutex);
            stage1_connections_[index] = conn;
            std::cout << "Connected to Stage1 server at " << worker << std::endl;
        } else {
            std::lock_guard<std::mutex> lock(stage2_connections_mutex);
            stage2_connections_[index] = conn;
            std::cout << "Connected to Stage2 server at " << worker << std::endl;
        }
    } catch (const boost::system::system_error& e) {
        std::cerr << "Error connecting to server " << member.endpoint << " on port " 
                << data_port << ": " << e.what() << std::endl;
        return false;
    }

    if (stage == 1) {
        std::thread result_thread = std::thread([this, conn]() {
            std::cout << "Result thread started" << std::endl;
            start_reading_results(conn);
            io_context_.run();
        });
        result_thread.detach();
    }

    return true;
}

void StormMaster::send_start_message(std::shared_ptr<Connection> conn, int stage) {
    StormMessage start_msg;
    if (stage == 1) {
        start_msg = StormMessage(START, dst_file_name_, op1_filename_);
    } else {
        start_msg = StormMessage(START, dst_file_name_, op2_filename_);
    }
    std::string serialized_start = serialize_storm_msg(start_msg);
    boost::asio::write(conn->data_socket, boost::asio::buffer(serialized_start + "\n"));
    std::cout << "Sent START message to stage " << stage << " server: " << conn->server_endpoint << std::endl;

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
                }
            }
        });
}

// void StormMaster::process_file() {
//     std::string local_filename = src_file_name_ + ".local";

//     while (true) {
//         std::lock_guard<std::mutex> lock1(stage1_connections_mutex), lock2(stage2_connections_mutex);
//         if (std::all_of(stage1_connections_.begin(), stage1_connections_.end(),
//                         [](const auto& c) { return c->ack_received; }) && 
//             std::all_of(stage2_connections_.begin(), stage2_connections_.end(),
//                         [](const auto& c) { return c->ack_received; })) {
//             std::cout << "All ACKs received. Starting file transmission." << std::endl;
//             break;
//         } 
//         else {
//             std::this_thread::sleep_for(std::chrono::milliseconds(100)); // Sleep for 100 milliseconds
//         }
//     }

//     try {
//         // Execute get command directly
//         dfs_client_->read_file(src_file_name_, local_filename);

//         std::ifstream infile(local_filename);
//         if (!infile.is_open()) {
//             std::cerr << "Failed to open local file: " << local_filename << std::endl;
//             return;
//         }

//         send_file_lines(infile);
        
//         infile.close();
//         std::remove(local_filename.c_str());
//     } catch (const std::exception& e) {
//         std::cerr << "DFS operation failed: " << e.what() << std::endl;
//     }
// }

void StormMaster::process_file() {
    std::string local_filename = src_file_name_ + ".local";

    // // Create DFSClient instance directly
    // boost::asio::io_context& io = io_context_;  // Use Master's io_context
    // DFSClient client(io, COORDINATOR_IP, DFS_PORT, false);  // non-interactive mode

    try {
        // Execute get command directly
        // client.read_file(src_file_name_, local_filename);

        std::ifstream infile(local_filename);
        if (!infile.is_open()) {
            std::cerr << "Failed to open local file: " << local_filename << std::endl;
            return;
        }

        send_file_lines(infile);
        
        infile.close();
        std::remove(local_filename.c_str());
    } catch (const std::exception& e) {
        std::cerr << "DFS operation failed: " << e.what() << std::endl;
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
                            << ": key=" << message.get_first_key() 
                            << ", value=" << message.get_first_value() << std::endl;

                    // Forward to stage2
                    size_t target_idx = std::hash<std::string>{}(message.get_first_key()) % stage2_connections_.size();
                    auto& target_conn = stage2_connections_[target_idx];

                    std::cout << "Forwarding data: " << message.get_first_value() << " to server: " << target_idx << std::endl;
                    

                    // Create new DATA message from RESULT
                    StormMessage data_msg(DATA, message.get_first_key(), message.get_first_value());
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
                    StormMessage stage1_ack_msg(STORM_ACK, "ACK", "Result forwarded");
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

void StormMaster::select_servers() {
    // TODO
    // if (num_tasks_ == 3) {
    //     stormServers_ = {
    //         "172.22.158.177",
    //         "172.22.94.177",
    //         "172.22.156.178",
    //         "172.22.158.177",
    //         "172.22.94.177",
    //         "172.22.156.178"
    //     };
    // } else if (num_tasks_ == 2) {
    //     stormServers_ = {
    //         "172.22.158.177",
    //         "172.22.94.177",
    //         "172.22.156.178",
    //         "172.22.94.177",
    //     };
    // }
    for (int i = 0; i < num_tasks_ ; i++) {
        Member worker = find_available_worker(1);
        stormServers_.push_back(worker.endpoint.address().to_string());
    }
    for (int i = 0; i < num_tasks_ ; i++) {
        Member worker = find_available_worker(2);
        stormServers_.push_back(worker.endpoint.address().to_string());
    }
}

void StormMaster::connect_to_servers() {
    size_t total_servers = num_tasks_ * 2;
    size_t stage1_count = num_tasks_;
    stage1_connections_.clear();
    stage2_connections_.clear();

    // Connect to all servers
    for (size_t i = 0; i < total_servers; i++) {
        const auto& server = stormServers_[i];
        // auto conn = std::make_shared<Connection>(io_context_, server+':'+ std::to_string(WORKER_STAGE1_PORT));
        std::shared_ptr<Connection> conn;
        std::string data_port;
        if (i < stage1_count) {
            data_port = std::to_string(WORKER_STAGE1_PORT);
            conn = std::make_shared<Connection>(io_context_, server + ':' + data_port);
        } else {
            data_port = std::to_string(WORKER_STAGE2_PORT);
            conn = std::make_shared<Connection>(io_context_, server + ':' + data_port);
        }
        // Parse endpoint string
        // std::string data_port = (i < stage1_count) ? std::to_string(WORKER_STAGE1_PORT) : std::to_string(WORKER_STAGE2_PORT);

        
        try {
            tcp::resolver resolver(io_context_);
            auto endpoints = resolver.resolve(server, data_port);
            boost::asio::connect(conn->data_socket, endpoints);

            if (i < stage1_count) {
                // Connection for stage1 contains an additional result socket
                auto result_endpoints = resolver.resolve(server, std::to_string(WORKER_RESULT_PORT));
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
    result_thread_ = std::thread([this]() {
        std::cout << "Result thread started" << std::endl;
        for (auto& conn : stage1_connections_) {
            start_reading_results(conn);
        }
        io_context_.run();
    });
    result_thread_.detach();
}

void StormMaster::send_start_message() {
    // Send START to stage1 servers
    StormMessage stage1_msg(START, dst_file_name_, op1_filename_);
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