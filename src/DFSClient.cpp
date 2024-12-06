#include "DFSClient.hpp"

DFSClient::DFSClient(boost::asio::io_context& io_context, const std::string& server_ip, 
            unsigned short server_port, bool interactive_mode)
    : io_context_(io_context)
    , socket_(io_context)
    , server_ip_(server_ip)
    , server_port_(server_port) {
    if (interactive_mode) {
        std::cout << "interactive mode" << std::endl;
        read_input();
    }
}

void DFSClient::async_create_file(std::string localfilename, std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    boost::asio::post(io_context_, [this, self, localfilename, HyDFSfilename, on_finish_callback]() {
        // Open the file asynchronously
        create_file_stream_ = std::make_shared<std::ifstream>(localfilename, std::ios::binary);
        if (!(*create_file_stream_)) {
            std::cerr << "Failed to open file: " << localfilename << std::endl;
            on_finish_callback();
            return;
        }

        tcp::resolver resolver(io_context_);
        auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
        // Connect asynchronously
        boost::asio::async_connect(socket_, endpoints, 
            [this, self, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, const tcp::endpoint& endpoint) {
                if (ec) {
                    std::cerr << "Connect error: " << ec.message() << std::endl;
                    on_finish_callback();
                    return;
                }

                // Send create message asynchronously
                async_send_create_message(HyDFSfilename, on_finish_callback);
            }
        );
    });
}

void DFSClient::async_send_create_message(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    DFSMessage message(CLIENT_CREATE, HyDFSfilename);
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send create message error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_wait_for_create_ack(HyDFSfilename, on_finish_callback);
            }
        });
}

void DFSClient::async_wait_for_create_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '\n',
        [this, self, read_buffer, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read create ack error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data);

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_CREATE_ACK) {
                std::cout << "File creation acknowledged by server." << std::endl;
                async_send_chunk_message(HyDFSfilename, on_finish_callback);
            } 
            else {
                std::cerr << "Failed to receive acknowledgment from server." << std::endl;
                on_finish_callback();
            }
        }
    );
}

void DFSClient::async_send_chunk_message(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda
    
    std::size_t chunk_size = CHUNK_SIZE;
    auto buffer = read_file_chunk(*create_file_stream_, chunk_size);
    if (buffer.empty()) {
        async_send_end_message(on_finish_callback);
        return;
    }

    DFSMessage message(CLIENT_WRITE_CHUNK, std::string(buffer.data(), buffer.size()));
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, self, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send chunk message error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_wait_for_chunk_ack(HyDFSfilename, on_finish_callback);
            }
        });
}

void DFSClient::async_wait_for_chunk_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '\n',
        [this, self, read_buffer, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read chunk ack error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data);

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_WRITE_CHUNK_ACK) {
                std::cout << "Chunk write acknowledged by server." << std::endl;
                async_send_chunk_message(HyDFSfilename, on_finish_callback);
            } 
            else {
                std::cerr << "Failed to receive acknowledgment from server." << std::endl;
                on_finish_callback();
            }
        }
    );
}

void DFSClient::async_send_end_message(std::function<void()> on_finish_callback) {
    DFSMessage message(CLIENT_WRITE_END, "");
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send end message error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_wait_for_write_ack(on_finish_callback);
            }
        });
}

void DFSClient::async_wait_for_write_ack(std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '\n',
        [self, read_buffer, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read end ack error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data);

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_WRITE_ACK) {
                std::cout << "File write successfully" << std::endl;
            } 
            else {
                std::cerr << "Failed to receive acknowledgment from server." << std::endl;
            }
            on_finish_callback();
        }
    );
}

void DFSClient::async_append_file(std::string localfilename, std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    boost::asio::post(io_context_, [this, self, localfilename, HyDFSfilename, on_finish_callback]() {
        // Open the file asynchronously
        create_file_stream_ = std::make_shared<std::ifstream>(localfilename, std::ios::binary);
        if (!(*create_file_stream_)) {
            std::cerr << "Failed to open file: " << localfilename << std::endl;
            on_finish_callback();
            return;
        }

        tcp::resolver resolver(io_context_);
        auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
        // Connect asynchronously
        boost::asio::async_connect(socket_, endpoints, 
            [this, self, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, const tcp::endpoint& endpoint) {
                if (ec) {
                    std::cerr << "Connect error: " << ec.message() << std::endl;
                    on_finish_callback();
                    return;
                }

                // Send append message asynchronously
                async_send_append_message(HyDFSfilename, on_finish_callback);
            }
        );
    });
}

void DFSClient::async_send_append_message(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    DFSMessage message(CLIENT_APPEND, HyDFSfilename);
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send append message error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_wait_for_append_ack(HyDFSfilename, on_finish_callback);
            }
        });
}

void DFSClient::async_wait_for_append_ack(std::string HyDFSfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '\n',
        [this, self, read_buffer, HyDFSfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read append ack error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data);

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_APPEND_ACK) {
                std::cout << "File append acknowledged by server." << std::endl;
                async_send_chunk_message(HyDFSfilename, on_finish_callback);
            } 
            else {
                std::cerr << "Failed to receive acknowledgment from server." << std::endl;
                on_finish_callback();
            }
        }
    );
}

void DFSClient::async_read_file(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    boost::asio::post(io_context_, [this, self, HyDFSfilename, localfilename, on_finish_callback]() {
        tcp::resolver resolver(io_context_);
        auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
        // Connect asynchronously
        boost::asio::async_connect(socket_, endpoints, 
            [this, self, HyDFSfilename, localfilename, on_finish_callback](const boost::system::error_code& ec, const tcp::endpoint& endpoint) {
                if (ec) {
                    std::cerr << "Connect error: " << ec.message() << std::endl;
                    on_finish_callback();
                    return;
                }

                async_send_read_message(HyDFSfilename, localfilename, on_finish_callback);
            }
        );
    });
}

void DFSClient::async_send_read_message(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback) {
    DFSMessage message(CLIENT_READ, HyDFSfilename);
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, HyDFSfilename, localfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send read message error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_wait_for_read_ack(HyDFSfilename, localfilename, on_finish_callback);
            }
        });
}

void DFSClient::async_wait_for_read_ack(std::string HyDFSfilename, std::string localfilename, std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '\n',
        [this, self, read_buffer, HyDFSfilename, localfilename, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read read ack error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data);

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_READ_ACK) {
                std::cout << "File read acknowledged by server." << std::endl;
                read_file_stream_ = std::make_shared<std::ofstream>(localfilename, std::ios::binary);
                async_read_chunk_message(on_finish_callback);
            } 
            else {
                std::cerr << "Failed to receive acknowledgment from server." << std::endl;
                on_finish_callback();
            }
        }
    );
}

void DFSClient::async_read_chunk_message(std::function<void()> on_finish_callback) {
    auto self = shared_from_this(); // For capturing in lambda

    auto read_buffer = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read_until(socket_, *read_buffer, '#',
        [this, self, read_buffer, on_finish_callback](const boost::system::error_code& ec, std::size_t length) {
            if (ec) {
                std::cerr << "Read chunk error: " << ec.message() << std::endl;
                on_finish_callback();
                return;
            }

            std::istream is(read_buffer.get());
            std::string data;
            std::getline(is, data, '#');

            DFSMessage message = deserialize_message(data);
            if (message.type == CLIENT_READ_CHUNK) {
                //std::cout << "Chunk read acknowledged by server." << std::endl;
                read_file_stream_->write(message.content.c_str(), message.content.size());
                async_send_read_chunk_ack(on_finish_callback);
            } else if (message.type == CLIENT_READ_END) {
                std::cout << "File read successfully" << std::endl;
                on_finish_callback();
            }
            else {
                std::cerr << "Failed to receive chunk from server." << std::endl;
            }
        }
    );
}

void DFSClient::async_send_read_chunk_ack(std::function<void()> on_finish_callback) {
    DFSMessage message(CLIENT_READ_CHUNK_ACK, "");
    std::string serialized_message = serialize_message(message);
    boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
        [this, on_finish_callback](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Send read chunk ack error: " << ec.message() << std::endl;
                on_finish_callback();
            } else {
                async_read_chunk_message(on_finish_callback);
            }
        });
}

void DFSClient::create_file(const std::string& localfilename, const std::string& HyDFSfilename) {
    std::ifstream file(localfilename, std::ios::binary);
    if (!file) {
        std::cerr << "Failed to open file: " << localfilename << std::endl;
        return;
    }

    if (cache_map_.find(HyDFSfilename) != cache_map_.end()) {
        cache_time_map_.erase(cache_map_[HyDFSfilename].second);
        cache_map_.erase(HyDFSfilename);
    }

    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
    boost::asio::connect(socket_, endpoints);

    send_create_message(HyDFSfilename);
    if (!wait_for_create_ack())
        return;

    std::cout << "Sending file data to server..." << std::endl;
    std::size_t chunk_size = CHUNK_SIZE;
    while (file) {
        auto buffer = read_file_chunk(file, chunk_size);
        if (!buffer.empty()) {
            send_chunk_message(buffer.data(), buffer.size());
            wait_for_chunk_ack();
        }
    }

    send_end_message();
    wait_for_write_ack();
    std::cout << "CREATEDONE" << std::endl;
}

void DFSClient::append_file(const std::string& localfilename, const std::string& HyDFSfilename) {
    std::ifstream file(localfilename, std::ios::binary);
    if (!file) {
        std::cerr << "Failed to open file: " << localfilename << std::endl;
        return;
    }

    if (cache_map_.find(HyDFSfilename) != cache_map_.end()) {
        cache_time_map_.erase(cache_map_[HyDFSfilename].second);
        cache_map_.erase(HyDFSfilename);
    }

    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
    boost::asio::connect(socket_, endpoints);

    send_append_message(HyDFSfilename);
    if (!wait_for_append_ack())
        return;

    std::cout << "Sending file data to server..." << std::endl;
    std::size_t chunk_size = CHUNK_SIZE;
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

void DFSClient::read_file(const std::string& HyDFSfilename, const std::string& localfilename) {
    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
    boost::asio::connect(socket_, endpoints);

    if (cache_map_.find(HyDFSfilename) != cache_map_.end()) {
        std::cout << "Cache hit." << std::endl;
        std::string cached_content = cache_map_[HyDFSfilename].first;

        std::ofstream file(localfilename, std::ios::binary);
        if (!file) {
            std::cerr << "Failed to open file: " << localfilename << std::endl;
            return;
        }

        file.write(cached_content.c_str(), cached_content.size());
        std::cout << "Get " << HyDFSfilename << " to " << localfilename << " successfully" << std::endl;
    }
    else {
        send_read_message(HyDFSfilename);
        if (!wait_for_read_ack()) {
            std::cout << HyDFSfilename << " does not exist on the server." << std::endl;
            return;
        }

        std::ofstream file(localfilename, std::ios::binary);
        if (!file) {
            std::cerr << "Failed to open file: " << localfilename << std::endl;
            return;
        }

        std::cout << "Receiving file data from server..." << std::endl;
        std::time_t current_time = std::time(nullptr);
        cache_map_[HyDFSfilename] = std::make_pair("", current_time);
        cache_time_map_[current_time] = HyDFSfilename;
        while (true) {
            auto buffer = receive_chunk_message();
            if (buffer.empty()) {
                break;
            }
            cache_map_[HyDFSfilename].first += std::string(buffer.begin(), buffer.end());
            process_chunk(buffer, file);
            send_read_chunk_ack();
        }
        std::cout << "Get " << HyDFSfilename << " to " << localfilename << " successfully" << std::endl;

        if (cache_map_.size() > CACHE_SIZE) {
            std::string oldest_filename = cache_time_map_.begin()->second;
            cache_map_.erase(oldest_filename);
            cache_time_map_.erase(cache_time_map_.begin());
        }
    }
    std::cout << "FETCHDONE" << std::endl;
}

void DFSClient::read_file_from_replica(const std::string& vm_name, const std::string& HyDFSfilename, const std::string& localfilename) {
    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(vm_name, std::to_string(server_port_));
    boost::asio::connect(socket_, endpoints);

    send_read_from_replicat_message(vm_name, HyDFSfilename);
    if (!wait_for_read_ack())
        return;

    std::ofstream file(localfilename, std::ios::binary);
    if (!file) {
        std::cerr << "Failed to open file: " << localfilename << std::endl;
        return;
    }

    std::cout << "Receiving file data from server..." << std::endl;
    while (true) {
        auto buffer = receive_chunk_message();
        if (buffer.empty()) {
            break;
        }
        process_chunk(buffer, file);
        send_read_chunk_ack();
    }
    std::cout << "Get " << HyDFSfilename << " to " << localfilename << " successfully" << std::endl;
}

void DFSClient::merge_file(const std::string& HyDFSfilename) {
    tcp::resolver resolver(io_context_);
    auto endpoints = resolver.resolve(server_ip_, std::to_string(server_port_));
    boost::asio::connect(socket_, endpoints);

    send_merge_message(HyDFSfilename);
    if (wait_for_merge_ack())
        std::cout << "Merge successful." << std::endl;
    else
        std::cerr << "Merge failed." << std::endl;
}

void DFSClient::multi_append_file(const std::string& filename, const std::vector<std::string>& vm_names, const std::vector<std::string>& local_filenames) {
    if (vm_names.size() != local_filenames.size()) {
        std::cerr << "The number of VM names and local filenames must be the same." << std::endl;
        return;
    }

    if (cache_map_.find(filename) != cache_map_.end()) {
        cache_time_map_.erase(cache_map_[filename].second);
        cache_map_.erase(filename);
    }

    std::vector<std::thread> threads;

    for (size_t i = 0; i < vm_names.size(); i++) {
        std::string vm_name = vm_names[i];
        std::string local_filename = local_filenames[i];

        threads.emplace_back([this, vm_name, local_filename, filename]() {
            try {
                boost::asio::io_context io_context;
                tcp::resolver resolver(io_context);
                auto endpoints = resolver.resolve(vm_name, std::to_string(server_port_));
                tcp::socket socket(io_context);

                std::cout << "Resolving " << vm_name << "..." << std::endl;

                boost::asio::connect(socket, endpoints);

                std::cout << "Connected to " << socket.remote_endpoint() << std::endl;

                send_multi_append_message(socket, filename, local_filename);
            } catch (const std::exception& e) {
                std::cerr << "Exception in thread: " << e.what() << std::endl;
            }
        });
    }

    // Join all threads
    for (auto& thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}

bool DFSClient::execute_command(const std::string& command) {
    std::istringstream iss(command);
    std::string cmd;
    iss >> cmd;

    if (cmd == "create") {
        std::string localfilename, HyDFSfilename;
        if (!(iss >> localfilename >> HyDFSfilename)) {
            std::cerr << "Invalid arguments for create command. Usage: create <localfilename> <HyDFSfilename>" << std::endl;
            return false;
        }
        create_file(localfilename, HyDFSfilename);
    } 
    else if (cmd == "get") {
        std::string HyDFSfilename, localfilename;
        if (!(iss >> HyDFSfilename >> localfilename)) {
            std::cerr << "Invalid arguments for get command. Usage: get <HyDFSfilename> <localfilename>" << std::endl;
            return false;
        }
        read_file(HyDFSfilename, localfilename);
    } 
    else if (cmd == "append") {
        std::string localfilename, HyDFSfilename;
        if (!(iss >> localfilename >> HyDFSfilename)) {
            std::cerr << "Invalid arguments for append command. Usage: append <localfilename> <HyDFSfilename>" << std::endl;
            return false;
        }
        append_file(localfilename, HyDFSfilename);
    }
    else if (cmd == "merge") {
        std::string HyDFSfilename;
        if (!(iss >> HyDFSfilename)) {
            std::cerr << "Invalid arguments for merge command. Usage: merge <HyDFSfilename>" << std::endl;
            return false;
        }
        merge_file(HyDFSfilename);
    }
    else if (cmd == "getfromreplica") {
        std::string vm_name, HyDFSfilename, localfilename;
        if (!(iss >> vm_name >> HyDFSfilename >> localfilename)) {
            std::cerr << "Invalid arguments for getfromreplica command. Usage: getfromreplica <VMname> <HyDFSfilename> <localfilename>" << std::endl;
            return false;
        }
        read_file_from_replica(vm_name, HyDFSfilename, localfilename);
    }
    else if (cmd == "multiappend") {
        std::string filename;
        if (!(iss >> filename)) {
            std::cerr << "Invalid arguments for multiappend command. Usage: multiappend <filename> <VMi> ... <VMj> localfiles <localfilenamei> ... <localfilenamej>" << std::endl;
            return false;
        }

        std::vector<std::string> tokens;
        std::string token;
        while (iss >> token) {
            tokens.push_back(token);
        }

        if (tokens.size() & 1) {
            std::cerr << "Invalid arguments for multiappend command. Usage: multiappend <VMi> ... <VMj> localfiles <localfilenamei> ... <localfilenamej>" << std::endl;
            return false;
        }

        std::vector<std::string> vm_names;
        std::vector<std::string> local_filenames;
        for (std::size_t i = 0; i < tokens.size() / 2; i++)
            vm_names.push_back(tokens[i]);
        for (std::size_t i = tokens.size() / 2; i < tokens.size(); i++)
            local_filenames.push_back(tokens[i]);

        multi_append_file(filename, vm_names, local_filenames);
    }
    else if (cmd == "exit") {
        std::cout << "Exiting DFSClient..." << std::endl;
        return false;
    }
    else {
        std::cerr << "Invalid command: " << cmd << std::endl;
    }

    return true;
}

void DFSClient::send_create_message(const std::string& file_path) {
    DFSMessage message(CLIENT_CREATE, file_path);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    std::cout << "File creation request sent to server." << std::endl;
}

void DFSClient::send_append_message(const std::string& file_path) {
    DFSMessage message(CLIENT_APPEND, file_path);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
    std::cout << "File append request sent to server." << std::endl;
}

bool DFSClient::wait_for_create_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::cout << "Received acknowledgment from server." << std::endl;
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_CREATE_ACK) {
        std::cout << "File creation acknowledged by server." << std::endl;
        return message.success;
    } 
    else {
        std::cerr << "Failed to receive acknowledgment from server." << std::endl;
        return false;
    }
}

bool DFSClient::wait_for_append_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::cout << "Received acknowledgment from server." << std::endl;
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_APPEND_ACK) {
        std::cout << "File append acknowledged by server." << std::endl;
        return message.success;
    } 
    else {
        std::cerr << "Failed to receive acknowledgment from server." << std::endl;
        return false;
    }
}

void DFSClient::wait_for_chunk_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_WRITE_CHUNK_ACK) {
        std::cout << "Chunk transmission successful, server acknowledged." << std::endl;
    } else {
        std::cerr << "Failed to receive acknowledgment from server." << std::endl;
    }
}

void DFSClient::send_chunk_message(const char* data, std::size_t length) {
    std::cout << "Sending chunk of size: " << length << std::endl;
    DFSMessage message(CLIENT_WRITE_CHUNK, std::string(data, length));
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

void DFSClient::send_end_message() {
    DFSMessage message(CLIENT_WRITE_END, "");
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

void DFSClient::wait_for_write_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_WRITE_ACK) {
        std::cout << "File write successfully" << std::endl;
    } else {
        std::cerr << "Failed to receive write acknowledgment from server." << std::endl;
    }
}

void DFSClient::send_read_message(const std::string& file_path) {
    DFSMessage message(CLIENT_READ, file_path);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

void DFSClient::send_read_from_replicat_message(const std::string& vm_name, const std::string& file_path) {
    DFSMessage message(CLIENT_READ, file_path + " " + vm_name);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

bool DFSClient::wait_for_read_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_READ_ACK) {
        std::cout << "File read acknowledged by server." << std::endl;
        return message.success;
    } else {
        std::cerr << "Failed to receive read acknowledgment from server." << std::endl;
        return false;
    }
}

std::vector<char> DFSClient::receive_chunk_message() {

    boost::asio::streambuf buffer;
    std::cout << "Starting read_until..." << std::endl;

    // char peek_buffer[1024];
    // size_t bytes_available = socket_.available();
    // std::cout << "Available bytes before read: " << bytes_available << std::endl;
    
    // size_t bytes = socket_.receive(boost::asio::buffer(peek_buffer, sizeof(peek_buffer)));
    // std::cout << "Received " << bytes << " bytes" << std::endl;
    // std::cout << "First 50 bytes: ";
    // for (size_t i = 0; i < std::min(bytes, size_t(50)); i++) {
    //     if (peek_buffer[i] == '#') {
    //         std::cout << "[#]";
    //     } else {
    //         std::cout << (isprint(peek_buffer[i]) ? peek_buffer[i] : '.');
    //     }
    // }
    // std::cout << std::endl;

    // std::cout << "Reading chunk message from server." << std::endl;
    boost::asio::read_until(socket_, buffer, '#');
    std::cout << "read_until completed." << std::endl;
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data, '#');

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_READ_CHUNK) {
        // std::cout << "Received chunk of size: " << message.content.size() << std::endl;
        return std::vector<char>(message.content.begin(), message.content.end());
    }
    else if (message.type == CLIENT_READ_END) {
        // std::cout << "Received end message from server." << std::endl;
        return {};
    }
    else {
        std::cerr << "Failed to receive chunk from server." << std::endl;
        return {};
    }
}

void DFSClient::process_chunk(const std::vector<char>& buffer, std::ofstream& file) {
    file.write(buffer.data(), buffer.size());
    //std::cout << "Processed chunk of size: " << buffer.size() << std::endl;
}

void DFSClient::send_read_chunk_ack() {
    DFSMessage message(CLIENT_READ_CHUNK_ACK, "");
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

void DFSClient::send_merge_message(const std::string& file_path) {
    DFSMessage message(CLIENT_MERGE, file_path);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket_, boost::asio::buffer(serialized_message));
}

bool DFSClient::wait_for_merge_ack() {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket_, buffer, '\n');
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_MERGE_ACK) {
        return message.success;
    } else {
        std::cerr << "Failed to receive merge acknowledgment from server." << std::endl;
        return false;
    }
}

void DFSClient::send_multi_append_message(tcp::socket& socket, const std::string& filename, const std::string& local_filename) {
    DFSMessage message(CLIENT_MULTI_APPEND, filename + " " + local_filename);
    std::string serialized_message = serialize_message(message);
    boost::asio::write(socket, boost::asio::buffer(serialized_message));
    wait_for_multi_append_ack(socket);
}

void DFSClient::wait_for_multi_append_ack(tcp::socket& socket) {
    boost::asio::streambuf buffer;
    boost::asio::read_until(socket, buffer, '\n');
    std::istream is(&buffer);
    std::string data;
    std::getline(is, data);

    DFSMessage message = deserialize_message(data);
    if (message.type == CLIENT_MULTI_APPEND_ACK) {
        std::cout << "File append successful, server " << socket.remote_endpoint().address().to_string() << " acknowledged." << std::endl;
    } 
    else {
        std::cerr << "Failed to receive multiappend acknowledgment from server." << std::endl;
    }
}  

void DFSClient::read_input() {
    std::string command;
    while (true) {
        std::cout << "Enter command: ";
        std::getline(std::cin, command);
        if (command.empty()) {
            continue;
        }

        if (!execute_command(command)) {
            break;
        }
    }
}

// int main(int argc, char* argv[]) {
    
//     try {
//         std::cout << "DFSClient starting. PID: " << getpid() 
//                   << " Parent PID: " << getppid() << std::endl;
//         boost::asio::io_context io_context;
//         // auto work_guard = boost::asio::make_work_guard(io_context);
//         bool interactive_mode = (argc == 1); // No args = interactive mode
        
//         DFSClient client(io_context, COORDINATOR_IP, DFS_PORT, interactive_mode);
        
//         // If not interactive, execute the command from args
//         if (!interactive_mode && argc >= 2) {
//             // Reconstruct command from arguments        
//             std::string command;
//             for (int i = 1; i < argc; i++) {
//                 command += argv[i];
//                 if (i < argc - 1) command += " ";
//             }
//             std::cout << "Non interactive mode, command: " << command << std::endl; 
//             client.execute_command(command);

//             // io_context.stop();
//         }

//         io_context.run();
        
//     } catch (std::exception& e) {
//         std::cerr << e.what() << std::endl;
//         return 1;
//     }
//     return 0;
// }
