#ifndef CLIENT_SESSION_HPP
#define CLIENT_SESSION_HPP

#include "DFSMessage.hpp"
#include "MessageDispatcher.hpp"
#include "DFSCommon.hpp"
#include <mutex>

#define REPLICA 3
#define QUORUM 2

using boost::asio::ip::tcp;

class ClientSession : public std::enable_shared_from_this<ClientSession> {
public:
    ClientSession(tcp::socket socket, 
    std::map<unsigned int, Member>& member_map, std::mutex& map_mutex, 
    std::unordered_map<std::string, FileInfo>& file_map, std::mutex& file_map_mutex) : 
        socket_(std::move(socket)), 
        client_endpoint_(socket_.remote_endpoint()),
        member_map_(member_map), 
        map_mutex_(map_mutex),
        file_map_(file_map),
        file_map_mutex_(file_map_mutex),
        write_count_(0),  
        send_count_(0) {
        dispatcher_.registerHandler(DFSMessageType::CLIENT_WRITE_START, [this](const DFSMessage& msg) {
            handleClientWriteStart(static_cast<const ClientWriteStartMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::CLIENT_WRITE_CHUNK, [this](const DFSMessage& msg) {
            handleClientWriteChunk(static_cast<const ClientWriteChunkMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::CLIENT_WRITE_END, [this](const DFSMessage& msg) {
            handleClientWriteEnd(static_cast<const ClientWriteEndMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::SERVER_WRITE_START, [this](const DFSMessage& msg) {
            handleServerWriteStart(static_cast<const ServerWriteStartMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::SERVER_WRITE_CHUNK, [this](const DFSMessage& msg) {
            handleServerWriteChunk(static_cast<const ServerWriteChunkMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::SERVER_WRITE_END, [this](const DFSMessage& msg) {
            handleServerWriteEnd(static_cast<const ServerWriteEndMessage&>(msg));
        });
        dispatcher_.registerHandler(DFSMessageType::SERVER_WRITE_ACK, [this](const DFSMessage& msg) {
            handleServerWriteAck(static_cast<const ServerWriteAckMessage&>(msg));
        });
    }

    void start() {
        read_message();
    }

private:
    void read_message() {
        auto self(shared_from_this());
        boost::asio::async_read(socket_, boost::asio::buffer(buffer_),
            [this, self](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    process_message(buffer_.data(), length);
                    read_message();
                } else {
                    std::cerr << "Error reading from client: " << ec.message() << std::endl;
                }
            });
    }

    void process_message(const char* data, std::size_t length) {
        std::string serialized_data(data, length);
        std::istringstream iss(serialized_data);
        boost::archive::text_iarchive ia(iss);
        std::shared_ptr<DFSMessage> message;
        ia >> message;
        dispatcher_.dispatch(*message);
    }

    void handleClientWriteStart(const ClientWriteStartMessage& msg) {
        hydfs_file_name_ = msg.filename;
    }

    void handleClientWriteChunk(const ClientWriteChunkMessage& msg) {
        std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string();
        write_file_chunk(write_path, msg.content.data(), msg.content.size());
    }

    void handleClientWriteEnd(const ClientWriteEndMessage& msg) {
        (void)msg;
        route_to_servers();
    }

    void handleServerWriteStart(const ServerWriteStartMessage& msg) {
        hydfs_file_name_ = msg.filename;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        if (file_map_.find(hydfs_file_name_) == file_map_.end())
            file_map_[hydfs_file_name_] = FileInfo();
        shard_name_ = hydfs_file_name_ + "_" + std::to_string(file_map_[hydfs_file_name_].shards.size());
        shard_id_ = file_map_[hydfs_file_name_].shards.size();
        file_map_[hydfs_file_name_].shards.push_back({shard_name_, false});
    }

    void handleServerWriteChunk(const ServerWriteChunkMessage& msg) {
        write_file_chunk(shard_name_, msg.content.data(), msg.content.size());
    }

    void handleServerWriteEnd(const ServerWriteEndMessage& msg) {
        (void)msg;
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        file_map_[hydfs_file_name_].shards[shard_id_].second = true;
        send_server_write_ack();
    }

    void handleServerWriteAck(const ServerWriteAckMessage& msg) {
        (void)msg;
        std::lock_guard<std::mutex> lock(write_count_mutex_);
        if (++write_count_ == QUORUM)
            send_client_write_ack();
    }

    void handleCompletion() {
        std::lock_guard<std::mutex> lock(send_count_mutex_);
        if (++send_count_ == 3) {
            std::string write_path = hydfs_file_name_ + "_" + client_endpoint_.address().to_string();
            delete_file(write_path);
        }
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

    void route_to_servers() {
        std::vector<Member> route_members = get_route_members();

        auto self(shared_from_this());
        for (const auto& member : route_members) {
            tcp::socket route_socket(socket_.get_executor());
            tcp::resolver resolver(socket_.get_executor());
            auto endpoints = resolver.resolve(member.endpoint.address().to_string(), std::to_string(member.endpoint.port()));
            boost::asio::async_connect(route_socket, endpoints,
                [this, self, route_socket = std::move(route_socket)](boost::system::error_code ec, tcp::endpoint) mutable {
                    if (!ec) {
                        send_server_write_start(std::move(route_socket));
                    } else {
                        std::cerr << "Error connecting to routed server: " << ec.message() << std::endl;
                    }
                });
        }
    }

    void send_server_write_start(tcp::socket route_socket) {
        ServerWriteStartMessage start_message(hydfs_file_name_);
        std::string serialized_start_message = serialize_message(start_message);
        auto self(shared_from_this());
        boost::asio::async_write(route_socket, boost::asio::buffer(serialized_start_message),
            [this, self, route_socket = std::move(route_socket)](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    send_server_write_chunk(std::move(route_socket));
                } else {
                    std::cerr << "Error routing start message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_chunk(tcp::socket route_socket) {
        // For simplicity, assuming one chunk here. Replace with actual chunk content.
        ServerWriteChunkMessage chunk_message("chunk content");
        std::string serialized_chunk_message = serialize_message(chunk_message);
        auto self(shared_from_this());
        boost::asio::async_write(route_socket, boost::asio::buffer(serialized_chunk_message),
            [this, self, route_socket = std::move(route_socket)](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    send_server_write_end(std::move(route_socket));
                } else {
                    std::cerr << "Error routing chunk message: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_end(tcp::socket route_socket) {
        ServerWriteEndMessage end_message;
        std::string serialized_end_message = serialize_message(end_message);
        auto self(shared_from_this());
        boost::asio::async_write(route_socket, boost::asio::buffer(serialized_end_message),
            [this, self, route_socket = std::move(route_socket)](boost::system::error_code ec, std::size_t /*length*/) mutable {
                if (!ec) {
                    wait_for_ack(std::move(route_socket));
                } else {
                    std::cerr << "Error routing end message: " << ec.message() << std::endl;
                }
                handleCompletion();
            });
    }

    void wait_for_ack(tcp::socket route_socket) {
        auto self(shared_from_this());
        boost::asio::async_read(route_socket, boost::asio::buffer(buffer_),
            [this, self](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    process_message(buffer_.data(), length);
                } else {
                    std::cerr << "Error reading ACK: " << ec.message() << std::endl;
                }
            });
    }

    void send_server_write_ack() {
        ServerWriteAckMessage message;
        std::string serialized_message = serialize_message(message);
        auto self(shared_from_this());
        boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
            [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    socket_.close();
                } else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    void send_client_write_ack() {
        ClientWriteAckMessage message;
        std::string serialized_message = serialize_message(message);
        auto self(shared_from_this());
        boost::asio::async_write(socket_, boost::asio::buffer(serialized_message),
            [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    socket_.close();
                } else {
                    std::cerr << "Error sending acknowledgment: " << ec.message() << std::endl;
                }
            });
    }

    tcp::socket socket_;
    tcp::endpoint client_endpoint_;
    std::array<char, 1024> buffer_;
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
};

#endif // CLIENT_SESSION_HPP