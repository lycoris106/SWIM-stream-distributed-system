#ifndef CLIENT_SESSION_HPP
#define CLIENT_SESSION_HPP

#include "DFSMessage.hpp"
#include "MessageDispatcher.hpp"
#include "DFSCommon.hpp"
#include <mutex>

#define REPLICA 1
#define QUORUM 1

using boost::asio::ip::tcp;

class ClientSession : public std::enable_shared_from_this<ClientSession> {
public:
    ClientSession(std::shared_ptr<tcp::socket> socket, 
    std::map<unsigned int, Member>& member_map, std::mutex& map_mutex, 
    std::unordered_map<std::string, FileInfo>& file_map, std::mutex& file_map_mutex) : 
        socket_(socket),
        client_endpoint_(socket_->remote_endpoint()),
        member_map_(member_map), 
        map_mutex_(map_mutex),
        file_map_(file_map),
        file_map_mutex_(file_map_mutex),
        write_count_(0),  
        send_count_(0) {
        dispatcher_.registerHandler(CLIENT_CREATE, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleClientCreate(msg, socket);
        });
        dispatcher_.registerHandler(CLIENT_APPEND, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleClientAppend(msg, socket);
        });
        dispatcher_.registerHandler(CLIENT_WRITE_START, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleClientWriteStart(msg, socket);
        });
        dispatcher_.registerHandler(CLIENT_WRITE_CHUNK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleClientWriteChunk(msg, socket);
        });
        dispatcher_.registerHandler(CLIENT_WRITE_END, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleClientWriteEnd(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_CREATE, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerCreate(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_CREATE_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerCreateAck(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_APPEND, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerAppend(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_APPEND_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerAppendAck(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_START, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteStart(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_START_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteStartAck(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_CHUNK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteChunk(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_CHUNK_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteChunkAck(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_END, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteEnd(msg, socket);
        });
        dispatcher_.registerHandler(SERVER_WRITE_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
            handleServerWriteAck(msg, socket);
        });
    }

    void start() {
        read_message();
    }

private:
    std::shared_ptr<tcp::socket> socket_;
    tcp::endpoint client_endpoint_;
    std::string hydfs_file_name_;
    std::map<unsigned int, Member>& member_map_;
    std::mutex& map_mutex_;
    std::unordered_map<std::string, FileInfo>& file_map_;
    std::mutex& file_map_mutex_;
    int shard_id_;
    std::string shard_name_;
    int write_count_;
    std::mutex write_count_mutex_;
    int send_count_;
    std::mutex send_count_mutex_;
    MessageDispatcher dispatcher_;
    std::unordered_map<std::shared_ptr<tcp::socket>, std::ifstream> file_streams_;

    void read_message() {
        auto self(shared_from_this());
        std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
        boost::asio::async_read(*socket_, *streambuf, boost::asio::transfer_at_least(1), 
            [this, self, streambuf](const boost::system::error_code& ec, std::size_t /*bytes_transferred*/) {
                if (!ec) {
                    std::istream is(streambuf.get());
                    if (!is) {
                        std::cerr << "Error: input stream is not in a good state." << std::endl;
                        return;
                    }
                    std::string request;
                    std::getline(is, request);
                    if (is.fail()) {
                        std::cerr << "Error: failed to read from input stream." << std::endl;
                        return;
                    }
                    
                    DFSMessage msg = deserialize_message(request);
                    process_message(request.c_str(), request.size(), socket_);
                } else {
                    std::cerr << "Error reading from client: " << ec.message() << std::endl;
                }
            }
        );
    }

    void process_message(const char* data, std::size_t length, std::shared_ptr<tcp::socket> socket) {
        std::string serialized_data(data, length);
        std::istringstream iss(serialized_data);
        boost::archive::text_iarchive ia(iss);
        DFSMessage message;
        ia >> message;
        std::cout << "Received message of type: " << get_message_type(message.type) << std::endl;
        std::cout << "Received data: " << message.content << std::endl;
        dispatcher_.dispatch(message, socket);
    }

    std::vector<Member> get_route_members() {
        unsigned int sha1_value = SHA1(hydfs_file_name_);
        std::vector<Member> route_members;

        {
            std::lock_guard<std::mutex> lock(map_mutex_);
            auto it = member_map_.upper_bound(sha1_value);
            int route_count = 0;

            // Select members with keys greater than the SHA1 value
            while (route_count < REPLICA && it != member_map_.end()) {
                route_members.push_back(it->second);
                ++it;
                ++route_count;
            }

            // Wrap around to the beginning of the map if needed
            if (route_count < REPLICA) {
                it = member_map_.begin();
                while (route_count < REPLICA && it != member_map_.end()) {
                    route_members.push_back(it->second);
                    ++it;
                    ++route_count;
                }
            }
        }

        return route_members;
    }

    void handleClientCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        std::cout << "Received create request for file: " << msg.content << std::endl;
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

    void handleClientAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        hydfs_file_name_ = msg.content;
        std::vector<Member> route_members = get_route_members();
        auto& member = route_members[0];
        std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
        tcp::resolver resolver(socket_->get_executor());
        auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
        boost::asio::async_connect(*route_socket, endpoints,
            [this, route_socket](boost::system::error_code ec, tcp::endpoint) mutable {
                if (!ec) {
                    send_server_append(route_socket);
                } 
                else {
                    std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                }
            });
    }

    void handleClientWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        hydfs_file_name_ = msg.content;
        read_message();
    }

    void handleClientWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string();
        write_file_chunk(write_path, msg.content.data(), msg.content.size());
        send_client_write_chunk_ack();
    }

    void handleClientWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)msg;
        (void)socket;
        std::vector<Member> route_members = get_route_members();

        auto self(shared_from_this());
        for (const auto& member : route_members) {
            std::shared_ptr<tcp::socket> route_socket = std::make_shared<tcp::socket>(socket_->get_executor());
            tcp::resolver resolver(socket_->get_executor());
            auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
            boost::asio::async_connect(*route_socket, endpoints,
                [this, self, route_socket](boost::system::error_code ec, tcp::endpoint) mutable {
                    if (!ec) {
                        send_server_write_start(route_socket);
                    } 
                    else {
                        std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                    }
                });
        }
    }

    void handleServerCreate(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        std::cout << "Handle server create" << std::endl;
        hydfs_file_name_ = msg.content;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        bool success = file_map_.find(hydfs_file_name_) == file_map_.end();
        send_server_create_ack(success);
    }

    void handleServerCreateAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        send_client_create_ack(msg.success);
    }

    void handleServerAppend(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        hydfs_file_name_ = msg.content;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        bool success = file_map_.find(hydfs_file_name_) != file_map_.end();
        send_server_append_ack(success);
    }

    void handleServerAppendAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        send_client_append_ack(msg.success);
    }

    void handleServerWriteStart(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        hydfs_file_name_ = msg.content;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        shard_name_ = hydfs_file_name_ + "_" + std::to_string(file_map_[hydfs_file_name_].shards.size());
        shard_id_ = file_map_[hydfs_file_name_].shards.size();
        file_map_[hydfs_file_name_].shards.push_back({shard_name_, false});
        send_server_write_start_ack();
    }

    void handleServerWriteStartAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)msg;
        std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string();
        std::ifstream file(write_path, std::ios::binary);
        if (!file) {
            std::cerr << "Failed to open file: " << write_path << std::endl;
            return;
        }
        file_streams_[socket] = std::move(file);
        handle_read_file_chunk(socket);
    }

    void handleServerWriteChunk(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)socket;
        write_file_chunk(shard_name_, msg.content.data(), msg.content.size());
        send_server_write_chunk_ack();
    }

    void handleServerWriteChunkAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)msg;
        handle_read_file_chunk(socket);
    }

    void handleServerWriteEnd(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        (void)msg;
        (void)socket;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        file_map_[hydfs_file_name_].shards[shard_id_].second = true;
        send_server_write_ack();
    }

    void handleServerWriteAck(const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        std::cout << "Handle server write ack" << std::endl;
        (void)msg;
        (void)socket;
        std::lock_guard<std::mutex> lock(write_count_mutex_);
        if (++write_count_ == QUORUM)
            send_client_write_ack();
    }

    void handleCompletion() {
        std::lock_guard<std::mutex> lock(send_count_mutex_);
        if (++send_count_ == REPLICA) {
            std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string();
            delete_file(write_path);
        }
    }

    void wait_for_ack(std::shared_ptr<tcp::socket> route_socket) {
        auto self(shared_from_this());
        std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
        boost::asio::async_read(*route_socket, *streambuf, boost::asio::transfer_at_least(1), 
            [this, self, streambuf, route_socket](const boost::system::error_code& ec, std::size_t /*bytes_transferred*/) {
                if (!ec) {
                    std::istream is(streambuf.get());
                    std::string request;
                    std::getline(is, request);
                    
                    DFSMessage msg = deserialize_message(request);
                    std::cout << "Received ACK: " << get_message_type(msg.type) << std::endl;
                    
                    process_message(request.c_str(), request.size(), route_socket);
                } else {
                    std::cerr << "Error reading from client: " << ec.message() << std::endl;
                }
            }
        );
    }

    void send_server_create(std::shared_ptr<tcp::socket> route_socket) {
        DFSMessage create_message(SERVER_CREATE, hydfs_file_name_);
        std::string serialized_create_message = serialize_message(create_message);
        auto self(shared_from_this());
        boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_create_message),
            [this, self, route_socket](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    std::cout << "Start waiting for ack" << std::endl;
                    wait_for_ack(route_socket);
                } 
                else {
                    std::cerr << "Error routing create message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_create_ack(bool success) {
        DFSMessage ack_message(SERVER_CREATE_ACK, "", success);
        std::string serialized_message = serialize_message(ack_message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
            [self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    std::cout << "Server create ack sent, then close socket" << std::endl;
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_client_create_ack(bool success) {
        DFSMessage ack_message(CLIENT_CREATE_ACK, "", success);
        std::string serialized_message = serialize_message(ack_message);
        serialized_message += '\n';
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
            [this, self, success](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    std::cout << "Client create ack sent, then close socket" << std::endl;
                    if (success) read_message();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_append(std::shared_ptr<tcp::socket> route_socket) {
        DFSMessage append_message(SERVER_APPEND, hydfs_file_name_);
        std::string serialized_append_message = serialize_message(append_message);
        auto self(shared_from_this());
        boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_append_message),
            [this, self, route_socket](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    wait_for_ack(route_socket);
                } 
                else {
                    std::cerr << "Error routing append message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_append_ack(bool success) {
        DFSMessage ack_message(SERVER_APPEND_ACK, "", success);
        std::string serialized_ack_message = serialize_message(ack_message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
            [self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    std::cout << "Server append ack sent, then close socket" << std::endl;
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_client_append_ack(bool success) {
        DFSMessage ack_message(CLIENT_APPEND_ACK, "", success);
        std::string serialized_ack_message = serialize_message(ack_message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
            [this, self, success](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    if (success) read_message();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_client_write_chunk_ack() {
        DFSMessage ack_message(CLIENT_WRITE_CHUNK_ACK, "");
        std::string serialized_ack_message = serialize_message(ack_message);
        serialized_ack_message += '\n';
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
            [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    read_message();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_start(std::shared_ptr<tcp::socket> route_socket) {
        DFSMessage start_message(SERVER_WRITE_START, hydfs_file_name_);
        std::string serialized_start_message = serialize_message(start_message);
        auto self(shared_from_this());
        boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_start_message, serialized_start_message.size()),
            [this, self, route_socket](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    wait_for_ack(route_socket);
                } 
                else {
                    std::cerr << "Error routing start message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_start_ack() {
        DFSMessage ack_message(SERVER_WRITE_START_ACK, "");
        std::string serialized_ack_message = serialize_message(ack_message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
            [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    read_message();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void handle_read_file_chunk(std::shared_ptr<tcp::socket> route_socket) {
        std::ifstream& file = file_streams_[route_socket];
        std::vector<char> buffer = read_file_chunk(file, 2);
        if (!buffer.empty()) {
            send_server_write_chunk(route_socket, buffer);
        } 
        else {
            send_server_write_end(route_socket);
        }
    }

    void send_server_write_chunk(std::shared_ptr<tcp::socket> route_socket, std::vector<char> buffer) {
        DFSMessage chunk_message(SERVER_WRITE_CHUNK, std::string(buffer.data(), buffer.size()));
        std::string serialized_chunk_message = serialize_message(chunk_message);
        auto self(shared_from_this());
        boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_chunk_message, serialized_chunk_message.size()),
            [this, self, route_socket](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    wait_for_ack(route_socket);
                } 
                else {
                    std::cerr << "Error routing chunk message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_chunk_ack() {
        DFSMessage ack_message(SERVER_WRITE_CHUNK_ACK, "");
        std::string serialized_ack_message = serialize_message(ack_message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_ack_message),
            [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    read_message();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_end(std::shared_ptr<tcp::socket> route_socket) {
        DFSMessage end_message(SERVER_WRITE_END, "");
        std::string serialized_end_message = serialize_message(end_message);
        auto self(shared_from_this());
        boost::asio::async_write(*route_socket, boost::asio::buffer(serialized_end_message, serialized_end_message.size()),
            [this, self, route_socket](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    wait_for_ack(route_socket);
                } 
                else {
                    std::cerr << "Error routing end message: " << ec.message() << std::endl;
                }
                handleCompletion();
            });
    }

    void send_server_write_ack() {
        DFSMessage message(SERVER_WRITE_ACK, "");
        std::string serialized_message = serialize_message(message);
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
            [self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    //socket_->close();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_client_write_ack() {
        std::cout << "Sending write acknowledgment to client..." << std::endl;
        DFSMessage message(CLIENT_WRITE_ACK, "");
        std::string serialized_message = serialize_message(message);
        serialized_message += '\n';
        auto self(shared_from_this());
        boost::asio::async_write(*socket_, boost::asio::buffer(serialized_message),
            [self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    //socket_->close();
                } 
                else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }
};

#endif // CLIENT_SESSION_HPP