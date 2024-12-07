#include "StormWorker.hpp"

StormWorker::StormWorker(boost::asio::io_context& io_context, const int (&stage_data_ports)[NUM_STAGES]):
    io_context_(io_context) {
    
    for (int i = 0; i < NUM_STAGES; ++i) {
        data_acceptors_.emplace_back(io_context, tcp::endpoint(tcp::v4(), stage_data_ports[i]));
        accept_data(i);
    }
}

StormWorker::~StormWorker() {
    io_context_.stop();
}

void StormWorker::accept_data(int stage) {
    auto conn = std::make_shared<tcp::socket>(io_context_);
    data_acceptors_[stage].async_accept(*conn, 
        [this, stage, conn](boost::system::error_code ec) {
            if (!ec) {
                std::cout << "Data connection from master: " 
                            << conn->remote_endpoint() << std::endl;
                read_data(stage, conn);
            }
            accept_data(stage);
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
        {
            if (message.key_values.size() < 2) {
                std::cerr << "Invalid START message received" << std::endl;
                break;
            }

            std::cout << "Received Stage" << stage 
                        << " START command with operation: " 
                        << message.key_values[0].first << std::endl;
            op_states_[stage] = message.id;
            op_filenames_[stage] = message.key_values[0].first;
            op_args_[stage] = message.key_values[0].second;
            stage_log_filenames_[stage] = message.key_values[1].first + "." + std::to_string(stage) + ".stormlog";
            state_local_filenames_[stage] = message.key_values[1].first + "." + std::to_string(stage) + ".statelocal";
            output_filename_ = message.key_values[1].first;
            // if (stage == 1) {
            //     if (std::filesystem::exists(output_filename_)) {
            //         std::filesystem::remove(output_filename_);
            //     }
            //     if (stage2_output_file_.is_open())
            //         stage2_output_file_.close();
            //     stage2_output_file_.open(output_filename_, std::ios::app);
            // }
            // add first line for stage_log_filenames_
            std::ofstream state_local_file(state_local_filenames_[stage]);
            state_local_file << "Storm Log" << std::endl;
            state_local_file.close();

            async_send_start_ack(stage, conn);
            break;
        }
        case DATA:
        {
            // std::cout << "Received Stage" << stage << " DATA: key=" 
            //             << message.get_first_key() << ", value=" << message.get_first_value() << std::endl;
            std::cout << "Received Stage" << stage << " DATA" << std::endl;
            if (op_states_[stage] == STATELESS_CHECKPOINT || op_states_[stage] == STATEFUL_CHECKPOINT) {
                std::cout << "Read storm log file for stage " << stage << std::endl;
                async_read_storm_log_file(stage, conn, message);
            } else {
                boost::asio::post(io_context_, [this, stage, conn, message]() {
                    post_run_op(stage, conn, message);
                });
            }
            break;
        }
        default: 
        {
            std::cerr << "Unknown message type received: " << message.type << std::endl;
            break;
        }
    }
}

void StormWorker::async_send_start_ack(int stage, std::shared_ptr<tcp::socket> conn) {
    auto ack_msg = std::make_shared<StormMessage>(START_ACK, "ACK", "Acknowledged");
    auto serialized_msg = std::make_shared<std::string>(serialize_storm_msg(*ack_msg) + "\n");
    
    boost::asio::async_write(
        *conn, 
        boost::asio::buffer(*serialized_msg),
        [this, stage, conn, serialized_msg](boost::system::error_code ec, std::size_t) {
            if (ec) {
                std::cerr << "Error sending ACK: " << ec.message() << std::endl;
            } else {
                read_data(stage, conn);
            }
        }
    );
}

void StormWorker::async_read_storm_log_file(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    std::string log_filename = stage_log_filenames_[stage];
    std::string local_log_path = log_filename + ".loglocal";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_read_file(log_filename, local_log_path, [this, dfs_client, local_log_path, stage, conn, message]() {
        boost::asio::post(io_context_, [this, dfs_client, local_log_path, stage, conn, message]() {
            post_check_duplicates(stage, conn, message);
        });
    });
}

void StormWorker::post_check_duplicates(int stage, std::shared_ptr<tcp::socket> conn, StormMessage message) {
    std::thread([this, stage, conn, message]() {
        std::string log_filename = stage_log_filenames_[stage];
        std::string local_log_path = log_filename + ".loglocal";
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
                // std::cout << "Read tupleId: " << id << ", numTuples: " << numTuples << std::endl;
                // std::cout << "Expected tupleId: " << message.id << std::endl;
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
        // if (find || op_states_[stage])
        if (find || op_states_[stage] != STATEFUL_CHECKPOINT)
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
            boost::asio::post(io_context_, [this, stage, message, conn, tuples]() {
                async_send_result_to_master(stage, message.id, conn, tuples);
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

        if (op_states_[stage] == STATELESS_CHECKPOINT || op_states_[stage] == STATEFUL_CHECKPOINT) {
            std::string log_filename = stage_log_filenames_[stage];
            std::string local_log_path = log_filename + ".loglocal";
            std::ofstream local_log_file(local_log_path, std::ios::app);
            local_log_file << message.id << " " << tuples.size() << "\n";
            for (const auto& tuple : tuples) {
                local_log_file << tuple.first << "|" << tuple.second << "\n";
            }
            local_log_file.close();
        } else if (op_states_[stage] == STATEFUL_NO_CHECKPOINT) {
            std::string state_filename = state_local_filenames_[stage];
            std::ofstream state_local_file(state_filename, std::ios::app);
            state_local_file << message.id << " " << tuples.size() << "\n";
            for (const auto& tuple : tuples) {
                state_local_file << tuple.first << "|" << tuple.second << "\n";
            }
            state_local_file.close();
        }
        if (stage == NUM_STAGES - 1) {
            std::string local_output_path = output_filename_ + ".outputlocal";
            std::ofstream local_output_file(local_output_path, std::ios::app);
            for (const auto& tuple : tuples) {
                local_output_file << tuple.first << "|" << tuple.second << "\n";
            }
            local_output_file.close();
        }

        if (op_states_[stage] == STATELESS_CHECKPOINT || op_states_[stage] == STATEFUL_CHECKPOINT) {
            boost::asio::post(io_context_, [this, stage, message, conn, tuples]() {
                async_append_to_storm_log_file(stage, message.id, conn, tuples);
            });
        } else {
            boost::asio::post(io_context_, [this, stage, message, conn, tuples]() {
                if (stage == NUM_STAGES - 1)
                    async_append_to_output(stage, message.id, conn, tuples);
                else
                    async_send_result_to_master(stage, message.id, conn, tuples);
            });
        }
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
        //std::string input = message.get_first_key() + "|" + message.get_first_value() + "\n";
        std::string input;
        // write(input_pipe[1], input.c_str(), input.length());
        if (op_states_[stage] == STATEFUL_CHECKPOINT) {
            input = stage_log_filenames_[stage] + ".loglocal" + "\n";
            write(input_pipe[1], input.c_str(), input.length());
        } else if (op_states_[stage] == STATEFUL_NO_CHECKPOINT) {
            input = state_local_filenames_[stage] + "\n";
            write(input_pipe[1], input.c_str(), input.length());
        }
        if (op_args_[stage] != "") {
            input = op_args_[stage] + "\n";
            write(input_pipe[1], input.c_str(), input.length());
        }
        for (const auto& kv : message.key_values) {
            input = kv.first + "|" + kv.second + "\n";
            // std::cout << "Stage" << stage << " Input: " << input;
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
            tuples.push_back(result_line);

            if (stage == 1 && stage2_output_file_.is_open()) {
                stage2_output_file_ << result_line << std::endl;
            }
        }
        
        // for (const auto& tuple : tuples)
        //     std::cout << "Stage" << stage << " Output: " << tuple << std::endl;
        if (op_states_[stage] == STATEFUL_CHECKPOINT) {
            std::string local_log_path = stage_log_filenames_[stage] + ".loglocal";
            std::remove(local_log_path.c_str());
        }

        free(line);
        fclose(fp);
        close(output_pipe[0]);

        int status;
        waitpid(pid, &status, 0);
    }
}

void StormWorker::async_append_to_storm_log_file(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples) {
    std::string log_filename = stage_log_filenames_[stage];
    std::string local_log_path = log_filename + ".loglocal";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_append_file(local_log_path, log_filename, [this, dfs_client, local_log_path, stage, tupleId, conn, tuples]() {
        std::remove(local_log_path.c_str());
        if (stage == NUM_STAGES - 1)
            async_append_to_output(stage, tupleId, conn, tuples);
        else {
            async_send_result_to_master(stage, tupleId, conn, tuples);
        }
    });
}

void StormWorker::async_append_to_output(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples) {
    std::string local_output_path = output_filename_ + ".outputlocal";
    std::shared_ptr<DFSClient> dfs_client = std::make_shared<DFSClient>(io_context_, COORDINATOR_IP, DFS_PORT, false);
    dfs_client->async_append_file(local_output_path, output_filename_, [this, dfs_client, local_output_path, stage, tupleId, conn, tuples]() {
        std::remove(local_output_path.c_str());
        async_send_result_to_master(stage, tupleId, conn, tuples);
    });
}

void StormWorker::async_send_result_to_master(int stage, long long tupleId, std::shared_ptr<tcp::socket> conn, std::vector<std::pair<std::string, std::string>> tuples) {
    StormMessage result_msg(RESULT, tupleId, tuples);
    std::string serialized_msg = serialize_storm_msg(result_msg);
    boost::asio::async_write(*conn, 
        boost::asio::buffer(serialized_msg + "\n"),
        [this, stage, conn, tupleId](boost::system::error_code ec, std::size_t) {
            if (ec) {
                std::cerr << "Error sending result: " << ec.message() << std::endl;
            } else {
                // std::cout << "Sent result " << tupleId << " to master" << std::endl;
                read_data(stage, conn);
            }
        });
}