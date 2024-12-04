#include "StormWorker.hpp"

StormWorker::StormWorker(boost::asio::io_context& io_context, int stage1_data_port, int stage1_result_port, int stage2_data_port, int stage2_result_port):
    io_context_(io_context) {
    
    data_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), stage1_data_port));
    result_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), stage1_result_port));
    data_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), stage2_data_port));
    result_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), stage2_result_port));

    result_socket_[0] = nullptr;
    result_socket_[1] = nullptr;

    accept_data1();
    accept_data2();
    accept_result_1();
    accept_result_2();
}

StormWorker::~StormWorker() {
    io_context_.stop();
}

void StormWorker::accept_data1() {
    auto conn = std::make_shared<tcp::socket>(io_context_);
    data_acceptors_[0].async_accept(*conn, 
        [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Stage1 data connection from master: " 
                            << conn->remote_endpoint() << std::endl;
                read_data(1, conn);
            }
            accept_data1();
        });
}

void StormWorker::accept_data2() {
    auto conn = std::make_shared<tcp::socket>(io_context_);
    data_acceptors_[1].async_accept(*conn, 
        [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Stage2 data connection from master: " 
                            << conn->remote_endpoint() << std::endl;
                read_data(2, conn);
            }
            accept_data2();
        });
}

void StormWorker::accept_result_1() {
    auto conn = std::make_shared<tcp::socket>(io_context_);
    result_acceptors_[0].async_accept(*conn, 
        [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Stage1 result connection from master: " 
                            << conn->remote_endpoint() << std::endl;
                result_socket_[0] = conn;
            }
            accept_result_1();
        });
}

void StormWorker::accept_result_2() {
    auto conn = std::make_shared<tcp::socket>(io_context_);
    result_acceptors_[1].async_accept(*conn, 
        [this, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Stage2 result connection from master: " 
                            << conn->remote_endpoint() << std::endl;
                result_socket_[1] = conn;
            }
            accept_result_2();
        });
}

void StormWorker::read_data(int stage, std::shared_ptr<tcp::socket> conn) {
    auto buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(*conn, *buffer, '\n',
        [this, conn, stage, buffer](boost::system::error_code ec, std::size_t) {
            if (!ec) {
                std::istream is(buffer.get());
                std::string message_line;
                std::getline(is, message_line);

                if (!message_line.empty()) {
                    auto message = deserialize_storm_msg(message_line);
                    async_handle_message(stage, conn, message);
                }
            }
        });
}

void StormWorker::async_handle_message(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    switch (message.type) {
        case START:
            std::cout << "Received Stage" << stage 
                        << " START command with operation: " 
                        << message.get_first_value() << std::endl;
            op_filenames_[stage] = message.get_first_value();
            op_states_[stage] = message.id;
            if (stage == 1) {
                stage1_log_filename_ = message.get_first_key() + ".1.stormlog";
                state1_log_filename_ = message.get_first_key() + ".1.statelog";
            }
            else if (stage == 2) {
                stage2_log_filename_ = message.get_first_key() + ".2.stormlog";
                state2_log_filename_ = message.get_first_key() + ".2.statelog";

                output_filename_ = message.get_first_key();
                if (std::filesystem::exists(output_filename_)) {
                    std::filesystem::remove(output_filename_);
                }
                if (stage2_output_file_.is_open())
                    stage2_output_file_.close();
                stage2_output_file_.open(output_filename_, std::ios::app);
            }
            async_send_ack(conn);
            read_data(stage, conn);
            break;
        case DATA:
            std::cout << "Received Stage" << stage << " DATA: key=" 
                        << message.get_first_key() << ", value=" << message.get_first_value() << std::endl;
            async_send_ack(conn);
            async_read_storm_log_file(stage, conn, message);
            break;
        case DATA_END: {
            std::cout << "Received Stage" << stage << " DATA_END signal" << std::endl;
            if (stage == 1) {
                //send_result_end();
            } 
            // else if (stage == 2 && stage2_output_file_.is_open()) {
                // stage2_output_file_.close();
            // }
            async_send_ack(conn);
            read_data(stage, conn);
            break;
        }
        default: 
            std::cerr << "Unknown message type received: " << message.type << std::endl;
            break;
    }
}

void StormWorker::async_send_ack(std::shared_ptr<tcp::socket> conn) {
    auto ack_msg = std::make_shared<StormMessage>(STORM_ACK, "ACK", "Acknowledged");
    auto serialized_msg = std::make_shared<std::string>(serialize_storm_msg(*ack_msg) + "\n");
    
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

void StormWorker::async_read_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
    std::string local_log_path = log_filename + ".local";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_read_file(log_filename, local_log_path, [this, dfs_client, local_log_path, stage, conn, message]() {
        boost::asio::post(io_context_, [this, dfs_client, local_log_path, stage, conn, message]() {
            post_check_duplicates(stage, conn, message);
        });
    });
}

void StormWorker::post_check_duplicates(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    std::thread([this, stage, conn, message]() {
        std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
        std::string local_log_path = log_filename + ".local";
        std::ifstream local_log_file(local_log_path);
        bool find = false;
        std::vector<std::string> results;
        if (local_log_file.is_open()) {
            std::string line;
            getline(local_log_file, line); // Read the first line
            while (getline(local_log_file, line)) {
                int id, numTuples;
                std::stringstream ss(line);
                ss >> id >> numTuples;
                std::cout << "Read tupleId: " << id << ", numTuples: " << numTuples << std::endl;
                std::cout << "Expected tupleId: " << message.id << std::endl;
                if (id == message.id) {
                    for (int i = 0; i < numTuples; i++) {
                        getline(local_log_file, line);
                        results.push_back(line);
                    }
                    find = true;
                    break;
                }
                // skip the tuples
                for (int i = 0; i < numTuples; i++) {
                    getline(local_log_file, line);
                }
            }
            local_log_file.close();
        }
        if (find || !op_states_[stage])
            std::remove(local_log_path.c_str());

        std::vector<std::pair<std::string, std::string>> tuples;
        for (const auto& result : results) {
            size_t delimiter_pos = result.find('|');
            if (delimiter_pos != std::string::npos) {
                std::string key = result.substr(0, delimiter_pos);
                std::string value = result.substr(delimiter_pos + 1);
                tuples.push_back({key, value});
            }
        }

        if (find) {
            boost::asio::post(io_context_, [this, stage, conn, tuples]() {
                async_send_result_to_master(stage, conn, tuples);
            });
        } else {
            boost::asio::post(io_context_, [this, stage, conn, message]() {
                post_run_op(stage, conn, message);
            });
        }
        
    }).detach();
}

void StormWorker::post_run_op(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    std::thread([this, stage, conn, message]() {
        std::vector<std::string> results;
        run_op(stage, message, results);

        std::vector<std::pair<std::string, std::string>> tuples;
        for (const auto& result : results) {
            size_t delimiter_pos = result.find('|');
            if (delimiter_pos != std::string::npos) {
                std::string key = result.substr(0, delimiter_pos);
                std::string value = result.substr(delimiter_pos + 1);
                tuples.push_back({key, value});
            }
        }

        std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
        std::string local_log_path = log_filename + ".local";
        std::ofstream local_log_file(local_log_path, std::ios::app);
        local_log_file << message.id << " " << tuples.size() << "\n";
        for (const auto& tuple : tuples) {
            local_log_file << tuple.first << "|" << tuple.second << "\n";
        }
        local_log_file.close();

        boost::asio::post(io_context_, [this, stage, conn, tuples]() {
            async_append_to_storm_log_file(stage, conn, tuples);
        });
    }).detach();
}

void StormWorker::run_op(int stage, StormMessage message, std::vector<std::string>& tuples) {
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
        std::string input = message.get_first_key() + "|" + message.get_first_value() + "\n";
        std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
        std::string local_log_path = log_filename + ".local";
        write(input_pipe[1], input.c_str(), input.length());
        if (op_states_[stage]) {
            input = local_log_path + "\n";
            write(input_pipe[1], input.c_str(), input.length());
        }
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
                tuples.push_back(result_line);
            } else if (stage == 2 && stage2_output_file_.is_open()) {
                tuples.push_back(result_line);
                stage2_output_file_ << result_line << std::endl;
            }
        }
        
        for (const auto& tuple : tuples)
            std::cout << "Result: " << tuple << std::endl;
        if (op_states_[stage])
            std::remove(local_log_path.c_str());

        free(line);
        fclose(fp);
        close(output_pipe[0]);

        int status;
        waitpid(pid, &status, 0);
    }
}

void StormWorker::async_append_to_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples) {
    std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
    std::string local_log_path = log_filename + ".local";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_append_file(local_log_path, log_filename, [this, dfs_client, local_log_path, stage, conn, tuples]() {
        std::remove(local_log_path.c_str());
        async_send_result_to_master(stage, conn, tuples);
    });
}

void StormWorker::async_send_result_to_master(int stage, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples) {
    StormMessage result_msg(RESULT, 0, tuples);
    std::string serialized_msg = serialize_storm_msg(result_msg);
    boost::asio::async_write(*result_socket_[stage-1], 
        boost::asio::buffer(serialized_msg + "\n"),
        [this, stage, conn](boost::system::error_code ec, std::size_t) {
            if (ec) {
                std::cerr << "Error sending result: " << ec.message() << std::endl;
            } else {
                async_wait_for_result_ack(stage, conn);
            }
        });
}

void StormWorker::async_wait_for_result_ack(int stage, std::shared_ptr<tcp::socket> conn) {
    auto buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(*result_socket_[stage-1], *buffer, '\n',
        [this, stage, conn, buffer](boost::system::error_code ec, std::size_t) {
            if (!ec) {
                std::istream is(buffer.get());
                std::string message_line;
                std::getline(is, message_line);
                auto message = deserialize_storm_msg(message_line);

                if (message.type != STORM_ACK) {
                    std::cerr << "Unexpected message type received instead of ACK" << std::endl;
                } else {
                    read_data(stage, conn);
                }
            } else {
                std::cerr << "Error waiting for ACK: " << ec.message() << std::endl;
            }
        });
}

// bool StormWorker::read_storm_log_file(int stage, int tupleId, std::vector<std::string>& tuples) {
//     long long local_file_id;
//     {
//         std::lock_guard<std::mutex> lock(local_file_id_mutex_);
//         local_file_id = local_file_id_++;
//     }

//     std::string log_filename = (stage == 1) ? stage1_log_filename_ : stage2_log_filename_;
//     std::string local_log_path = log_filename + "_" + std::to_string(local_file_id) + ".local";
//     dfs_client_->read_file(log_filename, local_log_path);

//     std::ifstream local_log_file(local_log_path);
//     if (!local_log_file.is_open()) {
//         std::cerr << "Failed to open local log file: " << local_log_path << std::endl;
//         return false;
//     }

//     std::string line;
//     getline(local_log_file, line); // Read the first line
//     bool find = false;
//     while (getline(local_log_file, line)) {
//         int id, numTuples;
//         std::stringstream ss(line);
//         ss >> id >> numTuples;
//         std::cout << "Read tupleId: " << id << ", numTuples: " << numTuples << std::endl;
//         std::cout << "Expected tupleId: " << tupleId << std::endl;
//         if (id == tupleId) {
//             for (int i = 0; i < numTuples; i++) {
//                 getline(local_log_file, line);
//                 tuples.push_back(line);
//             }
//             find = true;
//             break;
//         }
//         // skip the tuples
//         for (int i = 0; i < numTuples; i++) {
//             getline(local_log_file, line);
//         }
//     }
//     local_log_file.close();
//     std::remove(local_log_path.c_str());
//     return find;
// }