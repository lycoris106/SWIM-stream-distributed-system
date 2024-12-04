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
}

StormMaster::~StormMaster() {
    io_context_.stop(); 
}

void StormMaster::process_command(const std::string& command) {
    // Parse command and extract parameters
    std::istringstream command_stream(command);
    std::string storm, op1, state1, op2, state2, src_file, dst_file, num_tasks;

    if (command_stream >> storm >> op1 >> state1 >> op2 >> state2 >> src_file >> dst_file >> num_tasks) {
        op1_filename_ = op1;
        state1_ = state1 == "1";
        op2_filename_ = op2;
        state2_ = state2 == "1";
        src_file_name_ = src_file;
        dst_file_name_ = dst_file;
        num_tasks_ = std::stoi(num_tasks);
        num_stages_ = 2;

        init_stream_processing();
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
    stage++;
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

    std::cerr << "No available workers found for stage " << stage << std::endl;
    return Member();
}

void StormMaster::init_stream_processing() {
    for (auto& member : member_state_) {
        member.second = 0;
    }

    {
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        preq_tasks_left_ = num_stages_ + 2;   // create num_stages_ log files, read 1 source file, schedule tasks
    }
    {
        std::lock_guard<std::mutex> lock(stage_connections_mutex_);
        stage_connections_.resize(num_stages_, std::vector<std::shared_ptr<Connection>>(num_tasks_, nullptr));
    }
    {
        std::lock_guard<std::mutex> lock(buffers_mutex_);
        buffers_.resize(num_stages_, std::vector<std::queue<StormMessage>>(num_tasks_));
    }
    {
        std::lock_guard<std::mutex> lock(stage_tuple_ids_mutex_);
        stage_tuple_ids_.resize(num_stages_, 0); 
    }

    num_lines_read_ = 0;

    for (int i = 0; i < num_stages_; ++i) {
        async_create_storm_log(i);
    }
    async_read_source_file();

    for (int i = 0; i < num_stages_; ++i) {
        for (int j = 0; j < num_tasks_; ++j) {
            async_schedule_task(i, j);
        }
    }
}

void StormMaster::async_create_storm_log(int stage) {
    std::string storm_log_filename = dst_file_name_ + "." + std::to_string(stage) + ".stormlog";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_create_file(STORM_START_FILE, storm_log_filename, [this, dfs_client](){
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        std::cout << "async_create_storm_log -> Preq tasks left: " << preq_tasks_left_ << std::endl;
        if (--preq_tasks_left_ == 0) {
            boost::asio::post(io_context_, [this]() {
                post_read_local_file_line();
            });
        }
    });
}

void StormMaster::async_create_state_log(int stage) {
    std::string state_log_filename = dst_file_name_ + "." + std::to_string(stage) + ".statelog";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_create_file(STATE_START_FILE, state_log_filename, [this, dfs_client](){
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        std::cout << "async_create_state_log -> Preq tasks left: " << preq_tasks_left_ << std::endl;
        if (--preq_tasks_left_ == 0) {
            boost::asio::post(io_context_, [this]() {
                post_read_local_file_line();
            });
        }
    });
}

void StormMaster::async_read_source_file() {
    std::string local_filename = src_file_name_ + ".local";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_read_file(src_file_name_, local_filename, [this, dfs_client, local_filename](){
        src_file_stream_.open(local_filename);
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        std::cout << "async_read_source_file -> Preq tasks left: " << preq_tasks_left_ << std::endl;
        if (--preq_tasks_left_ == 0) {
            boost::asio::post(io_context_, [this]() {
                post_read_local_file_line();
            });
        }
    });
}

void StormMaster::async_schedule_task(int stage, int task_index) {
    Member member = find_available_worker(stage);
    std::cout << "Selected worker: " << member.endpoint << std::endl;

    std::string worker = member.endpoint.address().to_string();
    std::string data_port = (stage == 0) ? std::to_string(WORKER_STAGE1_PORT) : std::to_string(WORKER_STAGE2_PORT);
    std::string result_port = (stage == 0) ? std::to_string(WORKER_RESULT1_PORT) : std::to_string(WORKER_RESULT2_PORT);

    std::shared_ptr<Connection> conn = std::make_shared<Connection>(io_context_, worker + ':' + data_port);
    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(worker, data_port);
    boost::asio::async_connect(conn->data_socket, endpoints,
        [this, conn, stage, task_index, worker, data_port, result_port](boost::system::error_code ec, const tcp::endpoint& endpoint) {
            if (!ec) {
                tcp::resolver resolver(io_context_);
                auto result_endpoints = resolver.resolve(worker, result_port);
                boost::asio::async_connect(conn->result_socket, result_endpoints,
                    [this, conn, stage, task_index, worker, result_port](boost::system::error_code ec, const tcp::endpoint& endpoint) {
                        if (!ec) {
                            std::cout << "Connected to stage " << stage + 1 << " server at " << worker << std::endl;
                            async_send_start_message(conn, stage, task_index);
                        } else {
                            std::cerr << "Error connecting to server " << worker << " on port " 
                                    << result_port << ": " << ec.message() << std::endl;
                            // reschedule task
                            async_schedule_task(stage, task_index);
                        }
                    });
            } else {
                std::cerr << "Error connecting to server " << worker << " on port " 
                        << data_port << ": " << ec.message() << std::endl;
                // reschedule task
                async_schedule_task(stage, task_index);
            }
        });
}

void StormMaster::async_send_start_message(std::shared_ptr<Connection> conn, int stage, int task_index) {
    StormMessage start_msg(START, stage == 0 ? state1_ : state2_, dst_file_name_, (stage == 0) ? op1_filename_ : op2_filename_);
    std::string serialized_start = serialize_storm_msg(start_msg);
    boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialized_start + "\n"),
        [this, conn, stage, task_index](boost::system::error_code ec, std::size_t length) {
            if (!ec) {
                std::cout << "Sent START message to stage " << stage << " server: " << conn->server_endpoint << std::endl;
                auto buffer = std::make_shared<boost::asio::streambuf>();
                boost::asio::async_read_until(conn->data_socket, *buffer, '\n',
                    [this, conn, stage, buffer, task_index](boost::system::error_code ec, std::size_t length) {
                        if (!ec) {
                            std::istream is(buffer.get());
                            std::string message_line;
                            std::getline(is, message_line);
                            auto message = deserialize_storm_msg(message_line);

                            if (message.type == STORM_ACK) {
                                conn->ack_received = true;
                                std::cout << "ACK received from server." << std::endl;
                                
                                std::lock_guard<std::mutex> lock(stage_connections_mutex_);
                                stage_connections_[stage][task_index] = conn;
                                bool succ = true;
                                for (int i = 0; i < num_stages_; ++i) {
                                    for (int j = 0; j < num_tasks_; ++j) {
                                        if (stage_connections_[i][j] == nullptr || !stage_connections_[i][j]->ack_received) {
                                            succ = false;
                                            break;
                                        }
                                    }
                                }
                                if (succ) {
                                    std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
                                    std::cout << "async_send_start_message -> Preq tasks left: " << preq_tasks_left_ << std::endl;
                                    if (--preq_tasks_left_ == 0) {
                                        boost::asio::post(io_context_, [this]() {
                                            post_read_local_file_line();
                                        });
                                    }
                                }
                            } else {
                                std::cerr << "Unexpected message type received instead of ACK" << std::endl;
                                // reschedule task
                                async_schedule_task(stage, task_index);
                            }
                        } else {
                            std::cerr << "Error reading ACK: " << ec.message() << std::endl;
                            // reschedule task
                            async_schedule_task(stage, task_index);
                        }
                    });
            } else {
                std::cerr << "Error sending START message to server " << conn->server_endpoint << ": " << ec.message() << std::endl;
                // reschedule task
                async_schedule_task(stage, task_index);
            }
        });
}

void StormMaster::post_read_local_file_line() {
    std::thread([this]() {
        std::string line;
        std::cout << "Starting to read local file line" << std::endl;
        while (std::getline(src_file_stream_, line)) {
            std::string key = src_file_name_ + ":" + std::to_string(num_lines_read_++);
            boost::asio::post(io_context_, [this, key, line]() {
                async_push_kv_to_buffer(0, key, line);
            });
        }
        std::cout << "Finished reading local file" << std::endl;
        src_file_stream_.close();
        std::string local_filename = src_file_name_ + ".local";
        std::remove(local_filename.c_str());
    }).detach();
}

void StormMaster::async_push_kv_to_buffer(int stage, std::string key, std::string value) {
    long long tuple_id;
    {
        std::lock_guard<std::mutex> lock(stage_tuple_ids_mutex_);
        tuple_id = ++stage_tuple_ids_[stage];
    }
    StormMessage data_msg(DATA, tuple_id, key, value);
    std::cout << "Push DATA: " << data_msg.get_first_key() << " -> " << data_msg.get_first_value() << std::endl;
    
    size_t key_hash = std::hash<std::string>{}(key);
    int task_index = key_hash % num_tasks_;
    bool process_buffer = false;
    {
        std::lock_guard<std::mutex> lock(buffers_mutex_);
        if (buffers_[stage][task_index].empty()) {
            process_buffer = true;
        }
        buffers_[stage][task_index].push(data_msg);
        std::cout << "Stage " << stage << " Task " << task_index << " buffer size: " << buffers_[stage][task_index].size() << std::endl;
    }
    if (process_buffer) {
        std::cout << "Invoking async_process_buffer" << std::endl;
        async_process_buffer(stage, task_index);
    }
}

void StormMaster::async_process_buffer(int stage, int task_index) {
    std::lock_guard<std::mutex> lock(buffers_mutex_);
    if (!buffers_[stage][task_index].empty()) {
        auto message = buffers_[stage][task_index].front();
        
        std::shared_ptr<Connection> conn;
        {
            std::lock_guard<std::mutex> lock(stage_connections_mutex_);
            conn = stage_connections_[stage][task_index];
        }
        std::cout << "Start processing buffer: " << message.get_first_key() << " -> " << message.get_first_value() << std::endl;
        boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialize_storm_msg(message) + "\n"),
            [this, stage, task_index, conn, message](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    std::cout << "Sent DATA message: " << message.get_first_key() << " -> " << message.get_first_value() << " to server " << conn->server_endpoint << std::endl;
                    async_wait_result(stage, task_index);
                } else {
                    std::cerr << "Error sending DATA message to server " << conn->server_endpoint << ": " << ec.message() << std::endl;
                }
            });
    } else {
        std::cout << "No more tuples to process" << std::endl;
    }
}

void StormMaster::async_wait_result(int stage, int task_index) {
    std::shared_ptr<Connection> conn;
    {
        std::lock_guard<std::mutex> lock(stage_connections_mutex_);
        conn = stage_connections_[stage][task_index];
    }

    auto buffer = std::make_shared<boost::asio::streambuf>();
    std::cout << "Waiting for RESULT from " << conn->server_endpoint << std::endl;
    boost::asio::async_read_until(conn->result_socket, *buffer, '\n',
        [this, stage, task_index, buffer, conn](boost::system::error_code ec, std::size_t length) {
            if (!ec) {
                std::istream is(buffer.get());
                std::string result_line;
                std::getline(is, result_line);
                auto message = deserialize_storm_msg(result_line);

                if (message.type == RESULT) {
                    std::cout << "Received RESULT from " << conn->server_endpoint << std::endl;
                    {
                        std::lock_guard<std::mutex> lock(buffers_mutex_);
                        if (buffers_[stage][task_index].empty()) {
                            std::cerr << "Unexpected empty buffer" << std::endl;
                        } else if (buffers_[stage][task_index].front().id != message.id) {
                            std::cerr << "Unexpected tuple id received" << std::endl;
                        } else {
                            buffers_[stage][task_index].pop();
                        }

                        if (stage < num_stages_ - 1) {
                            for (const auto& kv : message.key_values) {
                                async_push_kv_to_buffer(stage+1, kv.first, kv.second);
                            }
                        }
                    }
                    async_process_buffer(stage, task_index);
                } else {
                    std::cerr << "Unexpected message type received instead of RESULT" << std::endl;
                }
            } else {
                std::cerr << "Error reading RESULT: " << ec.message() << std::endl;
            }
        });
}

// void StormMaster::async_send_file_line(std::pair<std::string, std::string> tuple) {
//     int tuple_id;
//     {
//         std::lock_guard<std::mutex> lock(stage1_tuple_id_mutex_);
//         tuple_id = stage1_tuple_id_++;
//     }

//     std::string key = tuple.first;
//     std::string value = tuple.second;

//     size_t key_hash = std::hash<std::string>{}(key);
//     std::lock_guard<std::mutex> lock(stage1_connections_mutex);
//     int worker_index = key_hash % stage1_connections_.size();
//     auto conn = stage1_connections_[worker_index];

//     StormMessage data_msg(DATA, tuple_id, tuple.first, tuple.second);
//     std::cout << "DATA: " << data_msg.get_first_key() << " -> " << data_msg.get_first_value() << std::endl;
//     std::string serialized_data = serialize_storm_msg(data_msg);
//     boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialized_data + "\n"),
//         [this, conn](boost::system::error_code ec, std::size_t length) {
//             if (!ec) {
//                 std::cout << "Sent DATA message to stage1 server: " << conn->server_endpoint << std::endl;
//                 auto buffer = std::make_shared<boost::asio::streambuf>();
//                 boost::asio::async_read_until(conn->data_socket, *buffer, '\n',
//                     [this, conn, buffer](boost::system::error_code ec, std::size_t length) {
//                         if (!ec) {
//                             std::istream is(buffer.get());
//                             std::string message_line;
//                             std::getline(is, message_line);
//                             auto message = deserialize_storm_msg(message_line);

//                             if (message.type == STORM_ACK) {
//                                 std::cout << "DATA ACK received from stage1 worker." << std::endl;
//                                 async_read_result(conn, 1);
//                                 boost::asio::post(io_context_, [this]() {
//                                     post_read_local_file_line();
//                                 });
//                             } else {
//                                 std::cerr << "Unexpected message type received instead of ACK" << std::endl;
//                             }
//                         } else {
//                             std::cerr << "Error reading ACK: " << ec.message() << std::endl;
//                         }
//                     });
//             } else {
//                 std::cerr << "Error sending DATA message to server " << conn->server_endpoint << ": " << ec.message() << std::endl;
//             }
//         });
// }

// void StormMaster::async_read_result(std::shared_ptr<Connection> conn, int stage) {
//     auto buffer = std::make_shared<boost::asio::streambuf>();
//     boost::asio::async_read_until(conn->result_socket, *buffer, '\n',
//         [this, conn, stage, buffer](boost::system::error_code ec, std::size_t length) {
//             if (!ec) {
//                 std::istream is(buffer.get());
//                 std::string result_line;
//                 std::getline(is, result_line);
//                 auto message = deserialize_storm_msg(result_line);

//                 if (message.type == RESULT) {
//                     std::cout << "Received RESULT from " << conn->server_endpoint << std::endl;
//                     if (stage == 1) {
//                         std::shared_ptr<std::queue<std::pair<std::string, std::string>>> tuples = std::make_shared<std::queue<std::pair<std::string, std::string>>>();
//                         for (const auto& kv : message.key_values) {
//                             tuples->push(kv);
//                         }
//                         async_send_stage2_tuples(conn, tuples);
//                     } else {
//                         StormMessage ack_msg(STORM_ACK, "ACK", "Result forwarded");
//                         std::string serialized_ack = serialize_storm_msg(ack_msg);
//                         boost::asio::async_write(conn->result_socket, boost::asio::buffer(serialized_ack + "\n"),
//                             [conn](boost::system::error_code ec, std::size_t length) {
//                                 if (!ec) {
//                                     std::cout << "Sent ACK to stage2 server: " << conn->server_endpoint << std::endl;
//                                 } else {
//                                     std::cerr << "Error sending ACK to stage2 server " << conn->server_endpoint << ": " << ec.message() << std::endl;
//                                 }
//                             });
//                     }
//                 } else if (message.type == RESULT_END) {
//                     // std::cout << "Received RESULT_END from " << conn->server_endpoint << std::endl;
//                     // conn->result_end_received = true;
//                     // if (stage == 1) {
//                     //     if (std::all_of(stage1_connections_.begin(), stage1_connections_.end(),
//                     //         [](const auto& c) { return c != nullptr && c->result_end_received; })) {
//                     //         send_data_end();
//                     //     }
//                     // } else {
//                     //     if (std::all_of(stage2_connections_.begin(), stage2_connections_.end(),
//                     //         [](const auto& c) { return c != nullptr && c->result_end_received; })) {
//                     //         send_data_end();
//                     //     }
//                     // }
//                 } else {
//                     std::cerr << "Unexpected message type received instead of RESULT" << std::endl;
//                 }
//             } else {
//                 std::cerr << "Error reading RESULT: " << ec.message() << std::endl;
//             }
//         });
// }

// void StormMaster::async_send_stage2_tuples(std::shared_ptr<Connection> stage1_conn, std::shared_ptr<std::queue<std::pair<std::string, std::string>>> tuples) {
//     if (tuples->empty()) {
//         // send ack back to stag1 conn
//         StormMessage ack_msg(STORM_ACK, "ACK", "Result forwarded");
//         std::string serialized_ack = serialize_storm_msg(ack_msg);
//         boost::asio::async_write(stage1_conn->result_socket, boost::asio::buffer(serialized_ack + "\n"),
//             [stage1_conn](boost::system::error_code ec, std::size_t length) {
//                 if (!ec) {
//                     std::cout << "Sent ACK to stage1 server: " << stage1_conn->server_endpoint << std::endl;
//                 } else {
//                     std::cerr << "Error sending ACK to stage1 server " << stage1_conn->server_endpoint << ": " << ec.message() << std::endl;
//                 }
//             });
//         return;
//     }

//     int tuple_id;
//     {
//         std::lock_guard<std::mutex> lock(stage2_tuple_id_mutex_);
//         tuple_id = stage2_tuple_id_++;
//     }

//     std::string key = tuples->front().first;
//     std::string value = tuples->front().second;
//     tuples->pop();

//     size_t key_hash = std::hash<std::string>{}(key);
//     std::lock_guard<std::mutex> lock(stage2_connections_mutex);
//     int worker_index = key_hash % stage2_connections_.size();
//     auto conn = stage2_connections_[worker_index];

//     StormMessage data_msg(DATA, tuple_id, key, value);
//     std::cout << "DATA: " << data_msg.get_first_key() << " -> " << data_msg.get_first_value() << std::endl;
//     std::string serialized_result = serialize_storm_msg(data_msg);
//     boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialized_result + "\n"),
//         [this, conn, stage1_conn, tuples](boost::system::error_code ec, std::size_t length) {
//             if (!ec) {
//                 std::cout << "Sent DATA message to stage2 server: " << conn->server_endpoint << std::endl;
//                 async_wait_for_stage2_ack(conn, stage1_conn, tuples);
//             } else {
//                 std::cerr << "Error sending DATA message to server " << conn->server_endpoint << ": " << ec.message() << std::endl;
//             }
//         });
// }

// void StormMaster::async_wait_for_stage2_ack(std::shared_ptr<Connection> conn, std::shared_ptr<Connection> stage1_conn, std::shared_ptr<std::queue<std::pair<std::string, std::string>>> tuples) {
//     auto buffer = std::make_shared<boost::asio::streambuf>();
//     boost::asio::async_read_until(conn->data_socket, *buffer, '\n',
//         [this, conn, stage1_conn, tuples, buffer](boost::system::error_code ec, std::size_t length) {
//             if (!ec) {
//                 std::istream is(buffer.get());
//                 std::string ack_line;
//                 std::getline(is, ack_line);
//                 auto ack_msg = deserialize_storm_msg(ack_line);

//                 if (ack_msg.type == STORM_ACK) {
//                     std::cout << "ACK received from stage2 worker." << std::endl;
//                     async_read_result(conn, 2);
//                     async_send_stage2_tuples(stage1_conn, tuples);
//                 } else {
//                     std::cerr << "Unexpected message type received instead of ACK" << std::endl;
//                 }
//             } else {
//                 std::cerr << "Error reading ACK: " << ec.message() << std::endl;
//             }
//         });
// }

// void StormMaster::create_storm_log(int stage) {
//     std::string storm_log_filename = dst_file_name_ + "." + std::to_string(stage) + ".stormlog";
//     std::lock_guard<std::mutex> lock(dfs_client_mutex_);
//     std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
//     dfs_client->create_file(STORM_START_FILE, storm_log_filename);
// }

// void StormMaster::post_create_storm_log(int stage) {
//     std::thread([this, stage]() {
//         create_storm_log(stage);
//         std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
//         if (--preq_tasks_left_ == 0) {
//             boost::asio::post(io_context_, [this]() {
//                 post_read_local_file_line();
//             });
//         }
//     }).detach();
// }

// void StormMaster::read_source_file() {
//     std::string local_filename = src_file_name_ + ".local";
//     std::lock_guard<std::mutex> lock(dfs_client_mutex_);
//     dfs_client_->read_file(src_file_name_, local_filename);
// }

// void StormMaster::post_read_source_file() {
//     std::thread([this]() {
//         read_source_file();
//         std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
//         if (--preq_tasks_left_ == 0) {
//             boost::asio::post(io_context_, [this]() {
//                 post_read_local_file_line();
//             });
//         }
//     }).detach();
// }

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