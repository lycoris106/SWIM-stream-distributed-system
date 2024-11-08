#include "ClientSession.hpp"

// %%% Message Handler - Merge %%%
void ClientSession::handleClientMerge(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::vector<Member> route_members = get_route_members();
    auto self(shared_from_this());
    for (const auto& member : route_members) {
        auto self(shared_from_this());
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        boost::asio::async_connect(*route_socket, endpoints,
            [this, self, route_socket](const boost::system::error_code& ec, const boost::asio::ip::tcp::endpoint&) {
                if (!ec) {
                    send_server_merge_version(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }
}

void ClientSession::handleServerMergeVersion(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    // get latest shard version for specified file
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    int version = 0;
    for (const auto& shard : file_map_[hydfs_file_name_].shards) {
        if (shard.second) {
            version++;
        }
        else {
            break;
        }
    }
    send_server_merge_version_ack(version);
}

void ClientSession::handleServerMergeVersionAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    int version = std::stoi(msg.content);
    std::lock_guard<std::mutex> lock(merge_mutex_);
    merge_count_++;
    if (version > merge_version_) {
        merge_version_ = version;
        std::lock_guard<std::mutex> lock(map_mutex_);
        merge_master_ = member_map_[SHA1(socket->remote_endpoint().address().to_string() + ":" + std::to_string(socket->remote_endpoint().port()))];
    }
    if (merge_count_ == REPLICA) {
        if (merge_version_ > 1) {
            auto self(shared_from_this());
            std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
            tcp::resolver resolver(socket_->get_executor());
            auto endpoints = resolver.resolve(merge_master_.endpoint.address().to_string(), std::to_string(merge_master_.endpoint.port()));
            boost::asio::async_connect(*route_socket, endpoints,
                [this, self, route_socket](const boost::system::error_code& ec, const boost::asio::ip::tcp::endpoint&) {
                    if (!ec) {
                        send_server_merge_master(route_socket);
                    } 
                    else {
                        std::cerr << "Error connecting to merge master: " << ec.message() << std::endl;
                    }
                });
        }
        else {
            send_client_merge_ack();
        }
    }
}

void ClientSession::handleServerMergeMaster(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    for (auto& shard : file_map_[hydfs_file_name_].shards) {
        if (shard.second != true) {
            throw std::runtime_error("Shard is not marked as true");
        }
    }

    std::cout << "Current replica server has been assigned as merge master for file: " << hydfs_file_name_ << std::endl;
    int shard_num = file_map_[hydfs_file_name_].shards.size();
    std::string target_shard_path = file_map_[hydfs_file_name_].shards[0].first;
    for (int shard = 1; shard < shard_num; shard++) {
        std::string source_shard_path = file_map_[hydfs_file_name_].shards[shard].first;
        std::ifstream source_file(source_shard_path, std::ios::binary);
        while (true) {
            std::vector<char> buffer = read_file_chunk(source_file, CHUNK_SIZE);
            if (buffer.empty())
                break;
            write_file_chunk(target_shard_path, buffer.data(), buffer.size());
        }
    }
    
    file_map_[hydfs_file_name_].shards.clear();
    file_map_[hydfs_file_name_].shards.push_back(std::make_pair(target_shard_path, true));
    std::cout << "Current master server has merged all shards for file: " << hydfs_file_name_ << std::endl;

    std::vector<Member> route_members = get_route_members();
    auto self(shared_from_this());
    for (const auto& member : route_members) {
        if (member.endpoint == local_member_.endpoint)  continue;
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        boost::asio::async_connect(*route_socket, endpoints,
            [this, self, route_socket](const boost::system::error_code& ec, const boost::asio::ip::tcp::endpoint&) {
                if (!ec) {
                    send_server_merge_start(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }
}

void ClientSession::handleServerMergeStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    hydfs_file_name_ = msg.content;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    file_map_[hydfs_file_name_].shards.clear();
    shard_name_ = hydfs_file_name_ + "_" + std::to_string(file_map_[hydfs_file_name_].shards.size());
    shard_id_ = file_map_[hydfs_file_name_].shards.size();
    file_map_[hydfs_file_name_].shards.push_back({shard_name_, false});
    if (std::filesystem::exists(shard_name_)) {  
        delete_file(shard_name_);
        std::ofstream file(shard_name_, std::ios::binary);
        file.close();
    }
    send_server_merge_start_ack();
}

void ClientSession::handleServerMergeStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    std::lock_guard<std::mutex> lock_file_map(file_map_mutex_);
    std::string write_path = file_map_[hydfs_file_name_].shards[0].first;
    std::ifstream file(write_path, std::ios::binary);
    if (!file) {
        std::cerr << "Master failed to open merged file: " << write_path << std::endl;
        return;
    }
    //std::lock_guard<std::mutex> lock_file_stream(merge_file_streams_mutex_);
    merge_file_streams_[socket] = std::move(file);
    handle_read_file_chunk_merge(socket);
}

void ClientSession::handleServerMergeChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)socket;
    write_file_chunk(shard_name_, msg.content.data(), msg.content.size());
    send_server_merge_chunk_ack();
}

void ClientSession::handleServerMergeChunkAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    handle_read_file_chunk_merge(socket);
}

void ClientSession::handleServerMergeEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::lock_guard<std::mutex> lock(file_map_mutex_);
    file_map_[hydfs_file_name_].shards[shard_id_].second = true;
    std::cout << "Replica server finish merging file: " << hydfs_file_name_ << std::endl;
    send_server_merge_ack();
}

void ClientSession::handleServerMergeAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::lock_guard<std::mutex> lock(merge_master_mutex_);
    merge_master_count_++;
    if (merge_master_count_ == REPLICA - 1) {
        send_server_merge_master_ack();
    }
}

void ClientSession::handleServerMergeMasterAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    (void)msg;
    (void)socket;
    std::cout << "Merge all the replica servers for file: " << hydfs_file_name_ << std::endl;
    send_client_merge_ack();
}
// %%% Message Handler - Merge %%%

// %%% Merge %%%
void ClientSession::send_server_merge_version(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage message(SERVER_MERGE_VERSION, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending merge version message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_version_ack(int version) {
    DFSMessage message(SERVER_MERGE_VERSION_ACK, std::to_string(version));
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec)
                std::cerr << "Error sending merge version acknowledgment: " << ec.message() << std::endl;
        });
}

void ClientSession::send_server_merge_master(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage message(SERVER_MERGE_MASTER, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending merge master message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_start(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage message(SERVER_MERGE_START, hydfs_file_name_);
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending merge start message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_start_ack() {
    DFSMessage message(SERVER_MERGE_START_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            } 
            else {
                std::cerr << "Error sending merge start acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::handle_read_file_chunk_merge(std::shared_ptr<tcp::socket> route_socket) {
    //std::lock_guard<std::mutex> lock(merge_file_streams_mutex_);
    auto& file = merge_file_streams_[route_socket];
    std::vector<char> buffer = read_file_chunk(file, CHUNK_SIZE);
    if (!buffer.empty()) {
        send_server_merge_chunk(route_socket, buffer);
    } 
    else {
        send_server_merge_end(route_socket);
    }
}

void ClientSession::send_server_merge_chunk(std::shared_ptr<tcp::socket> route_socket, std::vector<char> buffer) {
    DFSMessage chunk_message(SERVER_MERGE_CHUNK, std::string(buffer.data(), buffer.size()));
    std::string serialized_chunk_message = serialize_message(chunk_message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_chunk_message, serialized_chunk_message.size()),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending merge chunk message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_chunk_ack() {
    DFSMessage message(SERVER_MERGE_CHUNK_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [this, self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                read_message();
            } 
            else {
                std::cerr << "Error sending merge chunk acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_end(std::shared_ptr<tcp::socket> route_socket) {
    DFSMessage message(SERVER_MERGE_END, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_message),
        [this, self, route_socket](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (!ec) {
                wait_for_server(route_socket);
            } 
            else {
                std::cerr << "Error sending merge end message: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_ack() {
    DFSMessage message(SERVER_MERGE_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending merge acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_server_merge_master_ack() {
    DFSMessage message(SERVER_MERGE_MASTER_ACK, "");
    std::string serialized_message = serialize_message(message);
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending merge master acknowledgment: " << ec.message() << std::endl;
            }
        });
}

void ClientSession::send_client_merge_ack() {
    DFSMessage message(CLIENT_MERGE_ACK, "", true);
    std::string serialized_message = serialize_message(message);
    serialized_message += '\n';
    auto self(shared_from_this());
    boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
        [self](const boost::system::error_code& ec, std::size_t /*length*/) {
            if (ec) {
                std::cerr << "Error sending merge acknowledgment: " << ec.message() << std::endl;
            }
        });
}