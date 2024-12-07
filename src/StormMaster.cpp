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
    std::string storm, op1, state1, arg1, op2, state2, arg2, src_file, dst_file, num_tasks;

    if (command_stream >> storm >> op1 >> state1 >> op2 >> state2 >> src_file >> dst_file >> num_tasks) {
        num_stages_ = NUM_STAGES;
        op_filenames_.resize(num_stages_);
        op_filenames_[0] = op1;
        op_filenames_[1] = op2;
        op_states_.resize(num_stages_);
        op_states_[0] = std::stoi(state1);
        op_states_[1] = std::stoi(state2);
        op_args_.resize(num_stages_);
        op_args_[0] = "";
        op_args_[1] = "";
        src_file_name_ = src_file;
        dst_file_name_ = dst_file;
        num_tasks_ = std::stoi(num_tasks);

        while (command_stream >> arg1) {
            op_args_[0] += arg1 + " ";
        }
        op_args_[0].pop_back();

        init_stream_processing();
    } else {
        std::cerr << "Invalid command format. Expected: <op1> <state1> <op2> <state2> <src_file> <dst_file> <num_tasks> <arg1>" << std::endl;
    }

}

void StormMaster::memberCallback(const std::vector<Member>& members) {
    std::lock_guard<std::mutex> lock(member_states_mutex_);
    member_states_.clear();
    for (const auto& member : members) {
        member_states_.push_back({member, {}});
    }
}

void StormMaster::joinCallback(const Member& member) {
    std::lock_guard<std::mutex> lock(member_states_mutex_);
    auto it = std::find_if(member_states_.begin(), member_states_.end(),
        [&member](const auto& ms) { return ms.first.endpoint == member.endpoint; });
    if (it == member_states_.end()) {
        member_states_.push_back({member, {}});
    }
}

void StormMaster::failureCallback(const Member& member) {
    std::lock_guard<std::mutex> lock(member_states_mutex_);
    member_states_.erase(std::remove_if(member_states_.begin(), member_states_.end(),
        [&member](const auto& ms) { return ms.first.endpoint == member.endpoint; }),
        member_states_.end());
}

bool StormMaster::find_available_worker(int stage, Member& member) {
    std::lock_guard<std::mutex> lock(member_states_mutex_);
    std::sort(member_states_.begin(), member_states_.end(),
        [](const auto& ms1, const auto& ms2) { return ms1.second.size() < ms2.second.size(); });
    for (auto& ms : member_states_) {
        if (ms.first.endpoint != local_member_.endpoint && std::find(ms.second.begin(), ms.second.end(), stage) == ms.second.end()) {
            ms.second.push_back(stage);
            member = ms.first;
            return true;
        }
    }

    std::cerr << "No available workers found for stage " << stage << std::endl;
    return false;
}

void StormMaster::init_stream_processing() {
    {
        std::lock_guard<std::mutex> lock(member_states_mutex_);
        for (auto& ms : member_states_) {
            ms.second.clear();
        }
    }

    preq_tasks_left_ = num_stages_ + 3;   // create num_stages_ log files, create output file, read source file, schedule tasks

    connections_.clear();
    connections_.resize(num_stages_, std::vector<std::shared_ptr<Connection>>(num_tasks_, nullptr));

    num_lines_read_ = 0;
        
    for (size_t i = 0; i < buffers_.size(); ++i) {
        for (size_t j = 0; j < buffers_[i].size(); ++j) {
            if (!buffers_[i][j].empty()) {
                std::cerr << "Buffer is not empty" << std::endl;
                return;
            }
        }
    }

    buffers_.resize(num_stages_, std::vector<std::deque<StormMessage>>(num_tasks_));
    buffers_mutex_.resize(num_stages_);
    for (size_t i = 0; i < num_stages_; ++i) {
        buffers_mutex_[i].resize(num_tasks_);
        for (size_t j = 0; j < num_tasks_; ++j) {
            buffers_mutex_[i][j] = std::make_unique<std::mutex>();
        }
    }
    stage_tuple_ids_.resize(num_stages_, 0); 

    for (int i = 0; i < num_stages_; ++i)
        async_create_storm_log(i);
    async_create_output_file();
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
    dfs_client->async_create_file(STORM_LOG_START_FILE, storm_log_filename, [this, dfs_client](){
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        std::cout << "async_create_storm_log -> Preq tasks left: " << --preq_tasks_left_ << std::endl;
        if (preq_tasks_left_ == 0) {
            boost::asio::post(io_context_, [this]() {
                post_read_local_file_line();
            });
        }
    });
}

void StormMaster::async_create_output_file() {
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_create_file(STORM_OUT_START_FILE, dst_file_name_, [this, dfs_client](){
        std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
        std::cout << "async_create_output_file -> Preq tasks left: " << --preq_tasks_left_ << std::endl;
        if (preq_tasks_left_ == 0) {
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
        std::cout << "async_read_source_file -> Preq tasks left: " << --preq_tasks_left_ << std::endl;
        if (preq_tasks_left_ == 0) {
            boost::asio::post(io_context_, [this]() {
                post_read_local_file_line();
            });
        }
    });
}

void StormMaster::async_schedule_task(int stage, int task_index) {
    boost::asio::post(io_context_, [this, stage, task_index]() {
        Member member;
        if (!find_available_worker(stage, member))
            return;
        std::cout << "Selected worker: " << member.endpoint << std::endl;

        std::string worker = member.endpoint.address().to_string();
        std::string data_port = std::to_string(WORKER_STAGE_PORT[stage]);

        std::shared_ptr<Connection> conn = std::make_shared<Connection>(io_context_, worker + ':' + data_port);
        tcp::resolver resolver(io_context_);
        auto endpoints = resolver.resolve(worker, data_port);
        boost::asio::async_connect(conn->data_socket, endpoints,
            [this, conn, stage, task_index, worker](boost::system::error_code ec, const tcp::endpoint& endpoint) {
                if (!ec) {
                    std::cout << "Connected to stage " << stage << " server at " << worker << std::endl;
                    async_send_start_message(stage, task_index, conn);
                } else {
                    std::cerr << "Error connecting to server " << worker << ": " << ec.message() << std::endl;
                    // reschedule task
                    async_schedule_task(stage, task_index);
                }
            });
    });
}

void StormMaster::async_send_start_message(int stage, int task_index, std::shared_ptr<Connection> conn) {
    std::vector<std::pair<std::string, std::string>> start_kvs;
    start_kvs.push_back({op_filenames_[stage], op_args_[stage]});
    start_kvs.push_back({dst_file_name_, ""});
    StormMessage start_msg(START, op_states_[stage], start_kvs);
    std::string serialized_start = serialize_storm_msg(start_msg);
    boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialized_start + "\n"),
        [this, conn, stage, task_index](boost::system::error_code ec, std::size_t) {
            if (!ec) {
                std::cout << "Sent START message to stage " << stage << " server: " << conn->server_endpoint << std::endl;
                auto buffer = std::make_shared<boost::asio::streambuf>();
                boost::asio::async_read_until(conn->data_socket, *buffer, '\n',
                    [this, conn, stage, buffer, task_index](boost::system::error_code ec, std::size_t) {
                        if (!ec) {
                            std::istream is(buffer.get());
                            std::string message_line;
                            std::getline(is, message_line);
                            auto message = deserialize_storm_msg(message_line);

                            if (message.type == START_ACK) {
                                conn->ack_received = true;
                                {
                                    std::lock_guard<std::mutex> lock(connections_mutex_);
                                    connections_[stage][task_index] = conn;
                                }
                                std::cout << "START ACK received from server." << std::endl;
                                
                                std::lock_guard<std::mutex> lock(preq_tasks_left_mutex_);
                                if (preq_tasks_left_ > 0) {
                                    bool succ = true;
                                    for (int i = 0; i < num_stages_; ++i) {
                                        for (int j = 0; j < num_tasks_; ++j) {
                                            if (connections_[i][j] == nullptr || !connections_[i][j]->ack_received) {
                                                succ = false;
                                                break;
                                            }
                                        }
                                        if (!succ)
                                            break;
                                    }
                                    if (succ) {
                                        std::cout << "async_send_start_message -> Preq tasks left: " << --preq_tasks_left_ << std::endl;
                                        if (preq_tasks_left_ == 0) {
                                            boost::asio::post(io_context_, [this]() {
                                                post_read_local_file_line();
                                            });
                                        }
                                    }
                                } else {
                                    std::cout << "Successfully reschedule worker for " << stage << " " << task_index << std::endl;
                                    async_process_buffer(stage, task_index, false);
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
        std::cout << "Start to read local file line" << std::endl;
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
    boost::asio::post(io_context_, [this, stage, key, value]() {
        // long long tuple_id;
        // {
        //     std::lock_guard<std::mutex> lock(stage_tuple_ids_mutex_);
        //     tuple_id = ++stage_tuple_ids_[stage];
        // }
        // StormMessage data_msg(DATA, tuple_id, key, value);
        // std::cout << "Push DATA: " << data_msg.get_first_key() << " -> " << data_msg.get_first_value() << std::endl;
        
        size_t key_hash = std::hash<std::string>{}(key);
        int task_index = key_hash % num_tasks_;
        bool process_buffer = false;
        {
            std::lock_guard<std::mutex> lock(*buffers_mutex_[stage][task_index]);
            if (buffers_[stage][task_index].empty()) {
                process_buffer = true;
            }
            // buffers_[stage][task_index].push(data_msg);
            StormMessage data_msg(DATA, key, value);
            buffers_[stage][task_index].push_back(data_msg);
        }
        if (process_buffer) {
            // std::cout << "Invoking async_process_buffer" << std::endl;
            async_process_buffer(stage, task_index, true);
        }
    });
}

void StormMaster::async_process_buffer(int stage, int task_index, bool compact) {
    //boost::asio::post(io_context_, [this, stage, task_index]() {
        std::lock_guard<std::mutex> lock(*buffers_mutex_[stage][task_index]);
        if (!buffers_[stage][task_index].empty()) {
            if (compact) {
                long long tuple_id;
                {
                    std::lock_guard<std::mutex> lock(stage_tuple_ids_mutex_);
                    tuple_id = ++stage_tuple_ids_[stage];
                }
                std::vector<std::pair<std::string, std::string>> kvs;
                int batch = 0;
                while (!buffers_[stage][task_index].empty() && batch < BATCH_SIZE) {
                    auto msg = buffers_[stage][task_index].front();
                    buffers_[stage][task_index].pop_front();
                    for (const auto& kv : msg.key_values)
                        kvs.push_back(kv);
                    batch++;
                }
                buffers_[stage][task_index].push_front(StormMessage(DATA, tuple_id, kvs));
            }

            auto message = buffers_[stage][task_index].front();
            
            std::shared_ptr<Connection> conn;
            {
                std::lock_guard<std::mutex> lock(connections_mutex_);
                conn = connections_[stage][task_index];
            }
            // std::cout << "Start processing buffer: " << message.get_first_key() << " -> " << message.get_first_value() << std::endl;
            boost::asio::async_write(conn->data_socket, boost::asio::buffer(serialize_storm_msg(message) + "\n"),
                [this, stage, task_index, conn, message](boost::system::error_code ec, std::size_t length) {
                    if (!ec) {
                        //std::cout << "Sent DATA: " << message.get_first_key() << " -> " << message.get_first_value() << " to server " << conn->server_endpoint << std::endl;
                        async_wait_result(stage, task_index);
                    } else {
                        std::cerr << "Error sending DATA message to server " << conn->server_endpoint << ": " << ec.message() << std::endl;
                        // reschedule task
                        async_schedule_task(stage, task_index);
                    }
                });
        }
    //});
}

void StormMaster::async_wait_result(int stage, int task_index) {
    //boost::asio::post(io_context_, [this, stage, task_index]() {
        std::shared_ptr<Connection> conn;
        {
            std::lock_guard<std::mutex> lock(connections_mutex_);
            conn = connections_[stage][task_index];
        }

        auto buffer = std::make_shared<boost::asio::streambuf>();
        // std::cout << "Waiting for RESULT from " << conn->server_endpoint << std::endl;
        boost::asio::async_read_until(conn->data_socket, *buffer, '\n',
            [this, stage, task_index, buffer, conn](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    std::istream is(buffer.get());
                    std::string result_line;
                    std::getline(is, result_line);
                    auto message = deserialize_storm_msg(result_line);

                    if (message.type == RESULT) {
                        {
                            std::lock_guard<std::mutex> lock(*buffers_mutex_[stage][task_index]);
                            if (buffers_[stage][task_index].empty()) {
                                std::cerr << "Unexpected empty buffer" << std::endl;
                                std::cerr << "Received RESULT from " << conn->server_endpoint << ": " << message.key_values[0].first << " -> " << message.key_values[0].second << std::endl;
                                std::cerr << "Received tuple id: " << message.id << std::endl;
                            } else if (buffers_[stage][task_index].front().id != message.id) {
                                std::cerr << "Unexpected tuple id received" << std::endl;
                                std::cerr << "Received RESULT from " << conn->server_endpoint << ": " << message.key_values[0].first << " -> " << message.key_values[0].second << std::endl;
                                std::cerr << "Received tuple id: " << message.id << std::endl;
                            } else {
                                // buffers_[stage][task_index].pop();
                                buffers_[stage][task_index].pop_front();
                            }

                            for (const auto& kv : message.key_values) {
                                // std::cout << "Received RESULT from " << conn->server_endpoint << ": " << kv.first << " -> " << kv.second << std::endl;
                                if (stage < num_stages_ - 1)
                                    async_push_kv_to_buffer(stage+1, kv.first, kv.second);
                            }
                        }
                        async_process_buffer(stage, task_index, true);
                    } else {
                        std::cerr << "Unexpected message type received instead of RESULT" << std::endl;
                    }
                } else {
                    std::cerr << "Error reading RESULT: " << ec.message() << std::endl;
                    // reschedule task
                    async_schedule_task(stage, task_index);
                }
            });
    //});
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