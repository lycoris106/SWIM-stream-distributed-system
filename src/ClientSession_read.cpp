#include "ClientSession.hpp"

// %%% Message Handler - Read %%%
void ClientSession::handleClientRead(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)socket;
    tcp::resolver resolver(socket_->get_executor());
    std::istringstream iss(msg.content);
    iss >> hydfs_file_name_;
    std::string vm_name;
    if (iss >> vm_name) {
        auto endpoints = resolver.resolve(vm_name, std::to_string(socket_->remote_endpoint().port()));
        read_endpoints_ = endpoints.begin()->endpoint().address().to_string();
    }
    std::vector<Member> route_members = get_route_members();
    auto& member = route_members[0];
    auto self(shared_from_this());
    std::shared_ptr<boost::asio::ip::tcp::socket> route_socket = std::make_shared<boost::asio::ip::tcp::socket>(socket_->get_executor());
    auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
    if (!read_endpoints_.empty()) {
        endpoints = resolver.resolve(read_endpoints_, std::to_string(member.endpoint.port()));
    }
    boost::asio::async_connect(*route_socket, endpoints,
        [this, self, route_socket](const boost::system::error_code& ec, tcp::endpoint) {
            if (!ec) {
                send_server_read(route_socket);
            } 
            else {
                std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handleClientReadChunkAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)msg;
    (void)socket;
    handle_read_file_chunk_client();
}

void ClientSession::handleServerRead(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    bool success = file_map_.find(hydfs_file_name_) != file_map_.end();
    send_server_read_ack(success);
}

void ClientSession::handleServerReadAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)socket;
    send_client_read_ack(msg.success);
    if (!msg.success)   return;

    auto self(shared_from_this());
    std::vector<Member> route_members = get_route_members();
    for (const auto& member : route_members) {
        if (!read_endpoints_.empty() && member.endpoint.address().to_string() != read_endpoints_) {
            continue;
        }
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        read_file_paths_[route_socket] = hydfs_file_name_ + "_" + member.endpoint.address().to_string() + "_read_" + std::to_string(session_id_);
        boost::asio::async_connect(*route_socket, endpoints,
            [this, self, route_socket](const boost::system::error_code& ec, tcp::endpoint) {
                if (!ec) {
                    send_server_read_start(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }
}

void ClientSession::handleServerReadStart(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)socket;
    std::cout << "Receive request to read file: " << msg.content << std::endl;
    hydfs_file_name_ = msg.content;
    curret_read_shard_ = 0;
    // open corresponding shard file
    std::string shard_path = hydfs_file_name_ + "_" + std::to_string(curret_read_shard_);
    // check shared status
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    bool complete = file_map_[hydfs_file_name_].shards[curret_read_shard_].second;
    if (complete) {
        // open shard file
        read_file_stream_.open(shard_path, std::ios::binary);
        handle_read_file_chunk_read();
    } 
    else {
        send_server_read_end();
    }
}

void ClientSession::handleServerReadChunk(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    //std::lock_guard<std::mutex> lock(read_file_paths_mutex_);
    std::string write_path = read_file_paths_[socket];
    write_file_chunk(write_path, msg.content.data(), msg.content.size());
    send_server_read_chunk_ack(socket);
}

void ClientSession::handleServerReadChunkAck(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)msg;
    (void)socket;
    handle_read_file_chunk_read();
}

void ClientSession::handleServerReadEnd(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
    (void)socket;
    std::lock_guard<std::mutex> lock(read_count_mutex_);
    ++read_count_;
    int return_version = std::stoi(msg.content);
    if (return_version > read_version_ && read_count_ <= QUORUM) {
        //std::lock_guard<std::mutex> lock(read_file_paths_mutex_);
        read_version_ = return_version;
        latest_file_path_ = read_file_paths_[socket];
    }
    std::cout << "Read from replica server " << socket->remote_endpoint().address().to_string() << " completed." << std::endl;
    if (!read_endpoints_.empty() || read_count_ == QUORUM) {
        if (!std::filesystem::exists(latest_file_path_)) {
            std::ofstream file(latest_file_path_, std::ios::binary);
            if (!file) {
                std::cerr << "Coordinator failed to open temporary file: " << latest_file_path_ << std::endl;
                return;
            }
            file.close();
        }
        latest_file_stream_.open(latest_file_path_, std::ios::binary);
        handle_read_file_chunk_client();
    }
    else if (read_count_ == REPLICA) {
        for (const auto& [key, value] : read_file_paths_) {
            if (value != latest_file_path_) {
                delete_file(value);
            }
        }
    }
}
// %%% Message Handler - Read %%%

// %%% Read %%%
void ClientSession::send_server_read(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket) {
    DFSMessage message(SERVER_READ, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending read message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_read_ack(bool success) {
    std::cout << "Sending read acknowledgment to server..." << success << std::endl;
    DFSMessage message(SERVER_READ_ACK, "", success);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending read acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_client_read_ack(bool success) {
    DFSMessage message(CLIENT_READ_ACK, "", success);
    std::string serialized_message = serialize_message(message);
    serialized_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending read acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_read_start(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket) {
    DFSMessage message(SERVER_READ_START, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending read start message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handle_read_file_chunk_read() {
    std::vector<char> buffer = read_file_chunk(read_file_stream_, CHUNK_SIZE);
    if (!buffer.empty()) {
        send_server_read_chunk(buffer);
    } 
    else {
        // get next shard
        ++curret_read_shard_;
        std::string shard_path = hydfs_file_name_ + "_" + std::to_string(curret_read_shard_);
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        bool complete = curret_read_shard_ < file_map_[hydfs_file_name_].shards.size() ? 
            file_map_[hydfs_file_name_].shards[curret_read_shard_].second : false;
        if (complete) {
            std::cout << "Open next shard: " << shard_path << std::endl;
            read_file_stream_.close();
            read_file_stream_.open(shard_path, std::ios::binary);
            handle_read_file_chunk_read();
        } 
        else {
            std::cout << "Read all the complete shards for file: " << hydfs_file_name_ << std::endl;
            send_server_read_end();
        }
    }
}

void ClientSession::send_server_read_chunk(std::vector<char> buffer) {
    DFSMessage message(SERVER_READ_CHUNK, std::string(buffer.data(), buffer.size()));
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            }
            else {
                std::cerr << "Error sending read chunk message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_read_chunk_ack(std::shared_ptr<boost::asio::ip::tcp::socket> route_socket) {
    DFSMessage message(SERVER_READ_CHUNK_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            }
            else {
                std::cerr << "Error sending read chunk ack message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_read_end() {
    DFSMessage message(SERVER_READ_END, std::to_string(curret_read_shard_));
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending read end message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handle_read_file_chunk_client() {
    std::vector<char> buffer = read_file_chunk(latest_file_stream_, CHUNK_SIZE);
    // std::cout << "Print buffer content: ";
    // std::cout.write(buffer.data(), buffer.size());
    // std::cout << std::endl;
    //send_client_read_length(socket_, buffer);
    if (!buffer.empty()) {
        send_client_read_chunk(socket_, buffer);
    } 
    else {
        send_client_read_end(socket_);
    }
    if (buffer.empty())
        delete_file(latest_file_path_);
}

// prefix length
void ClientSession::send_client_read_length(std::shared_ptr<tcp::socket> socket, std::vector<char> buffer) {
    DFSMessage message;
    if (!buffer.empty()) {
        message = DFSMessage(CLIENT_READ_CHUNK, std::string(buffer.data(), buffer.size()));
    } 
    else {
        message = DFSMessage(CLIENT_READ_END, "");
    }
    std::string serialized_message = serialize_message(message);
    uint32_t length = htonl(serialized_message.size());
    auto self(shared_from_this());
    boost::asio::async_write(*socket, boost::asio::buffer(&length, sizeof(length)),
        [this, self, socket, buffer](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                if (!buffer.empty()) {
                    send_client_read_chunk(socket, buffer);
                } 
                else {
                    send_client_read_end(socket);
                }
            }
            else {
                std::cerr << "Error sending read length message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_client_read_chunk(std::shared_ptr<tcp::socket> socket, std::vector<char> buffer) {
    DFSMessage message(CLIENT_READ_CHUNK, std::string(buffer.data(), buffer.size()));
    std::string serialized_message = serialize_message(message);
    serialized_message += '#';
    // std::cout << "send_client_read_chunk" << serialized_message << std::endl;
    auto self(shared_from_this());
    boost::asio::async_write(*socket, boost::asio::buffer(serialized_message),
        [this, self, socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                // std::cout << "client_read_chunk sent" << std::endl;
                read_message();
            }
            else {
                std::cerr << "Error sending read chunk message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_client_read_end(std::shared_ptr<tcp::socket> socket) {
    DFSMessage message(CLIENT_READ_END, "");
    std::string serialized_message = serialize_message(message);
    serialized_message += '#';
    std::cout << "send_client_read_end" << std::endl;
    auto self(shared_from_this());
    boost::asio::async_write(*socket, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending read end message: " << ec.message() << std::endl;
            }
        });
}
// %%% Read %%%