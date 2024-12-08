#include "ClientSession.hpp"

// %%% Message Handler - Write %%%
void ClientSession::handleClientCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::vector<Member> route_members = get_route_members();
    auto& member = route_members[0];
    auto self(shared_from_this());
    std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
    tcp::resolver resolver(socket_->get_executor());
    auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
    boost::asio::async_connect(*route_socket, endpoints,
        [this, self, route_socket](const boost::system::error_code& ec, const boost::asio::ip::tcp::endpoint&) {
            if (!ec) {
                send_server_create(route_socket);
            } 
            else {
                std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handleClientAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::vector<Member> route_members = get_route_members();
    auto& member = route_members[0];
    auto self(shared_from_this());
    std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
    tcp::resolver resolver(socket_->get_executor());
    auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
    boost::asio::async_connect(*route_socket, endpoints,
        [this, self, route_socket](const boost::system::error_code& ec, tcp::endpoint) {
            if (!ec) {
                send_server_append(route_socket);
            } 
            else {
                std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handleClientWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string() + "_write_" + std::to_string(session_id_);
    write_file_chunk(write_path, msg.content.data(), msg.content.size());
    send_client_write_chunk_ack();
}

void ClientSession::handleClientWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::vector<Member> route_members = get_route_members();

    auto self(shared_from_this());
    for (const auto& member : route_members) {
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        boost::asio::async_connect(*route_socket, endpoints,
            [this, self, route_socket](const boost::system::error_code& ec, tcp::endpoint) {
                if (!ec) {
                    send_server_write_start(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }
}

void ClientSession::handleClientMultiAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    std::istringstream iss(msg.content);
    iss >> hydfs_file_name_ >> multi_append_file_;
    multi_append_ = true;
    std::vector<Member> route_members = get_route_members();

    auto self(shared_from_this());
    for (const auto& member : route_members) {
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        boost::asio::async_connect(*route_socket, endpoints,
            [this, self, route_socket](const boost::system::error_code& ec, tcp::endpoint) {
                if (!ec) {
                    send_server_write_start(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }
}

void ClientSession::handleServerCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    bool success = file_map_.find(hydfs_file_name_) == file_map_.end();
    send_server_create_ack(success);
}

void ClientSession::handleServerCreateAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    send_client_create_ack(msg.success);
}

void ClientSession::handleServerAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    bool success = file_map_.find(hydfs_file_name_) != file_map_.end();
    send_server_append_ack(success);
}

void ClientSession::handleServerAppendAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    send_client_append_ack(msg.success);
}

void ClientSession::handleServerWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    std::cout << "Receive request to write file: " << msg.content << std::endl;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    shard_name_ = hydfs_file_name_ + "_" + std::to_string(file_map_[hydfs_file_name_].shards.size());
    shard_id_ = file_map_[hydfs_file_name_].shards.size();
    file_map_[hydfs_file_name_].shards.push_back({shard_name_, false});
    if (std::filesystem::exists(shard_name_)) {  
        delete_file(shard_name_);
        std::ofstream file(shard_name_, std::ios::binary);
        file.close();
    }
    send_server_write_start_ack();
}

void ClientSession::handleServerWriteStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string() + "_write_" + std::to_string(session_id_);
    if (multi_append_) write_path = multi_append_file_;
    if (!std::filesystem::exists(write_path)) {
        std::ofstream file(write_path, std::ios::binary);
        if (!file) {
            std::cerr << "Coordinator failed to open temporary file: " << write_path << std::endl;
            return;
        }
        file.close();
    }
    std::ifstream file(write_path, std::ios::binary);
    if (!file) {
        std::cerr << "Coordinator failed to open temporary file: " << write_path << std::endl;
        return;
    }
    //std::lock_guard<std::mutex> lock(write_file_streams_mutex_);
    write_file_streams_[socket] = std::move(file);
    handle_read_file_chunk_write(socket);
}

void ClientSession::handleServerWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    write_file_chunk(shard_name_, msg.content.data(), msg.content.size());
    send_server_write_chunk_ack();
}

void ClientSession::handleServerWriteChunkAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    handle_read_file_chunk_write(socket);  
}

void ClientSession::handleServerWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    file_map_[hydfs_file_name_].shards[shard_id_].second = true;
    std::cout << "Replica server finish writing shard: " << shard_name_ << std::endl;
    send_server_write_ack();
}

void ClientSession::handleServerWriteAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::lock_guard<std::mutex> lock(write_count_mutex_);
    ++write_count_;
    if (write_count_ == QUORUM && !multi_append_) {
        send_client_write_ack();
    }
    if (write_count_ == REPLICA && multi_append_) {
        send_client_multi_append_ack();
    }
}
// %%% Message Handler - Write %%%

// %%% Write %%%
void ClientSession::send_server_create(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage create_message(SERVER_CREATE, hydfs_file_name_);
    std::string serialized_create_message = serialize_message(create_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_create_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error routing create message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_create_ack(bool success) {
    DFSMessage ack_message(SERVER_CREATE_ACK, "", success);
    std::string serialized_message = serialize_message(ack_message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
        });
}

void ClientSession::send_client_create_ack(bool success) {
    DFSMessage ack_message(CLIENT_CREATE_ACK, "", success);
    std::string serialized_message = serialize_message(ack_message);
    serialized_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [this, self, success](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                if (success) read_message();
            } 
            else {
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_append(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage append_message(SERVER_APPEND, hydfs_file_name_);
    std::string serialized_append_message = serialize_message(append_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_append_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error routing append message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_append_ack(bool success) {
    DFSMessage ack_message(SERVER_APPEND_ACK, "", success);
    std::string serialized_ack_message = serialize_message(ack_message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
        });
}

void ClientSession::send_client_append_ack(bool success) {
    DFSMessage ack_message(CLIENT_APPEND_ACK, "", success);
    std::string serialized_ack_message = serialize_message(ack_message);
    serialized_ack_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
        [this, self, success](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                if (success) read_message();
            } 
            else {
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_client_write_chunk_ack() {
    DFSMessage ack_message(CLIENT_WRITE_CHUNK_ACK, "");
    std::string serialized_ack_message = serialize_message(ack_message);
    serialized_ack_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            } 
            else {
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_write_start(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage start_message(SERVER_WRITE_START, hydfs_file_name_);
    std::string serialized_start_message = serialize_message(start_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_start_message, serialized_start_message.size()),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error routing start message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_write_start_ack() {
    DFSMessage ack_message(SERVER_WRITE_START_ACK, "");
    std::string serialized_ack_message = serialize_message(ack_message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            } 
            else {
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handle_read_file_chunk_write(std::shared_ptr<tcp::socket> route_socket) {
    //std::lock_guard<std::mutex> lock(write_file_streams_mutex_);
    std::ifstream& file = write_file_streams_[route_socket];
    std::vector<char> buffer = read_file_chunk(file, CHUNK_SIZE);
    if (!buffer.empty()) {
        send_server_write_chunk(route_socket, buffer);
    } 
    else {
        send_server_write_end(route_socket);
    }
}

void ClientSession::send_server_write_chunk(std::shared_ptr<tcp::socket> route_socket, std::vector<char> buffer) {
    DFSMessage chunk_message(SERVER_WRITE_CHUNK, std::string(buffer.data(), buffer.size()));
    std::string serialized_chunk_message = serialize_message(chunk_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_chunk_message, serialized_chunk_message.size()),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error routing chunk message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_write_chunk_ack() {
    DFSMessage ack_message(SERVER_WRITE_CHUNK_ACK, "");
    std::string serialized_ack_message = serialize_message(ack_message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            } 
            else {
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_write_end(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage end_message(SERVER_WRITE_END, "");
    std::string serialized_end_message = serialize_message(end_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_end_message, serialized_end_message.size()),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) mutable {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error routing end message: " << ec.message() << std::endl;
            }            
            handle_server_write_completion();
        });
}

void ClientSession::handle_server_write_completion() {
    if (multi_append_)  return;
    std::lock_guard<std::mutex> lock(send_count_mutex_);
    if (++send_count_ == REPLICA) {
        std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string() + "_write_" + std::to_string(session_id_);
        delete_file(write_path);
    }
}

void ClientSession::send_server_write_ack() {
    DFSMessage message(SERVER_WRITE_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
        });
}

void ClientSession::send_client_write_ack() {
    DFSMessage message(CLIENT_WRITE_ACK, "");
    std::string serialized_message = serialize_message(message);
    serialized_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
        });
}
// %%% Write %%%


void ClientSession::send_client_multi_append_ack() {
    DFSMessage message(CLIENT_MULTI_APPEND_ACK, "");
    std::string serialized_message = serialize_message(message);
    serialized_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
        });
}
// %%% Write %%%

// %%% Recover %%%

DFSMessage ClientSession::receiveSerializedMessage(std::shared_ptr<tcp::socket> socket) {
    // Read message size
    uint32_t message_size;
    boost::asio::read(*socket, boost::asio::buffer(&message_size, sizeof(message_size)));

    // Read the actual message
    std::vector<char> buffer(message_size);
    boost::asio::read(*socket, boost::asio::buffer(buffer));
    
    return deserialize_message(std::string(buffer.begin(), buffer.end()));
}

void ClientSession::receiveShard(std::shared_ptr<tcp::socket> socket) {
    try {
        while (true) {
            DFSMessage message = receiveSerializedMessage(socket);
            
            if (message.type == RECOVER_SHARD_END) {
                std::cout << "Completed receiving shard " << current_write_shard_ << std::endl;
                shard_name_ = hydfs_file_name_ + "_" + std::to_string(current_write_shard_);
                file_map_[hydfs_file_name_].shards.push_back({shard_name_, true});
                current_write_shard_++;
                break;
            }

            if (message.type == RECOVER_SHARD_CHUNK) {
                std::cout << "Received chunk: " << message.content.size() << " bytes" << std::endl;
                writeShardChunk(message);

            }
        }
    } catch (const boost::system::system_error& e) {
        std::cerr << "Error receiving shard " << current_write_shard_ 
                    << ": " << e.what() << std::endl;
        throw; // Propagate error to caller
    }
}

void ClientSession::handleRecoverWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    try {
        std::cout << "Starting recovery for file: " << msg.content << std::endl;
        
        // Initialize recovery state
        hydfs_file_name_ = msg.content;
        current_write_shard_ = 0;

        // Send acknowledgment
        sendSerializedMessage(DFSMessage(RECOVER_START_ACK, ""), socket);

        // Receive all shards
        while (true) {
            try {
                receiveShard(socket);
            } catch (const boost::system::system_error& e) {
                if (e.code() == boost::asio::error::eof) {
                    std::cout << "Transfer completed successfully" << std::endl;
                    break;
                }
                throw; // Rethrow other errors
            }
        }

    } catch (const std::exception& e) {
        std::cerr << "Recovery failed: " << e.what() << std::endl;
    }
}



void ClientSession::writeShardChunk(const DFSMessage& msg) {

    std::cout << "Writing chunk for shard: " << std::to_string(current_write_shard_) << std::endl;
    shard_name_ = hydfs_file_name_ + "_" + std::to_string(current_write_shard_);

    write_file_chunk(shard_name_, msg.content.data(), msg.content.size());


}



void ClientSession::handleRecoverStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    (void)msg;
    std::cout << "Received recover start ack" << std::endl;
    
}


void ClientSession::sendSerializedMessage(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    std::string serialized = serialize_message(msg);
    uint32_t size = serialized.size();
    
    // Send size then data
    boost::asio::write(*socket, boost::asio::buffer(&size, sizeof(size)));
    boost::asio::write(*socket, boost::asio::buffer(serialized));
}

void ClientSession::sendShard(const std::string& filename, int shard_num, std::shared_ptr<tcp::socket> socket) {
    std::string shard_path = filename + "_" + std::to_string(shard_num);
    std::ifstream file(shard_path, std::ios::binary);
    
    if (!file) {
        std::cerr << "Failed to open shard: " << shard_path << std::endl;
        return;
    }

    // Send chunks
    std::vector<char> buffer(CHUNK_SIZE);
    while (file.read(buffer.data(), CHUNK_SIZE) || file.gcount() > 0) {
        DFSMessage chunk_msg(RECOVER_SHARD_CHUNK, 
                            std::string(buffer.data(), file.gcount()));
        sendSerializedMessage(chunk_msg, socket);
    }

    // Send end marker
    sendSerializedMessage(DFSMessage(RECOVER_SHARD_END, ""), socket);
}

void ClientSession::send_recover_start(const std::string& filename, std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage message(RECOVER_WRITE_START, filename);
    std::string serialized_message = serialize_message(message);

    boost::asio::write(*route_socket, boost::asio::buffer(serialized_message));
    DFSMessage ack_message = receiveSerializedMessage(route_socket);
    // wait_for_server_sync(route_socket);
}

void ClientSession::recoverStartWrite(Member& member, const std::string& filename) {
    // From handleClientWriteEnd()
    hydfs_file_name_ = filename;
    recover_write_ = true;
    auto self(shared_from_this());
    std::cout << "Starting to recover replica..." << std::endl;

    try {
        // Connect to target member
        auto route_socket = std::make_shared<tcp::socket>(socket_->get_executor());

        boost::asio::connect(*route_socket, 
            tcp::resolver(socket_->get_executor()).resolve(
                member.endpoint.address().to_string(), 
                std::to_string(member.endpoint.port())
            )
        );

        // Send recovery start message
        send_recover_start(filename, route_socket);
        
        // Send all available shards
        for (size_t shard_num = 0; 
            shard_num < file_map_[filename].shards.size() && 
            file_map_[filename].shards[shard_num].second; 
            ++shard_num) 
        {
            std::cout << "Replicating shard: " << shard_num << std::endl;
            sendShard(filename, shard_num, route_socket);
        }

    } catch (const boost::system::system_error& e) {
        std::cerr << "Recovery error: " << e.what() << std::endl;
    }

    std::cout << "Replica re-replication completed." << std::endl;
}


// %%% Recover %%%