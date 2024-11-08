#include "ClientSession.hpp"

ClientSession::ClientSession(std::shared_ptr<tcp::socket> socket, Member local_member,
    std::map<unsigned int, Member>& member_map, std::mutex& map_mutex, 
    std::unordered_map<std::string, FileInfo>& file_map, std::mutex& file_map_mutex) : 
    socket_(socket),
    local_member_(local_member),
    member_map_(member_map), 
    map_mutex_(map_mutex),
    file_map_(file_map),
    file_map_mutex_(file_map_mutex),
    write_count_(0),  
    send_count_(0), 
    multi_append_(false),
    curret_read_shard_(0),
    current_write_shard_(0),
    read_count_(0), 
    read_version_(0),
    merge_count_(0), 
    merge_version_(0), 
    merge_master_count_(0),
    recover_write_(false) {
    
    if (socket_->is_open()) {
        client_endpoint_ = socket_->remote_endpoint();
    }
    // %%% Message Handler - Write %%%
    dispatcher_.registerHandler(CLIENT_CREATE, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientCreate(msg, socket);
    });
    dispatcher_.registerHandler(CLIENT_APPEND, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientAppend(msg, socket);
    });
    dispatcher_.registerHandler(CLIENT_WRITE_CHUNK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientWriteChunk(msg, socket);
    });
    dispatcher_.registerHandler(CLIENT_WRITE_END, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientWriteEnd(msg, socket);
    });
    dispatcher_.registerHandler(CLIENT_MULTI_APPEND, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientMultiAppend(msg, socket);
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
    // %%% Message Handler - Write %%%

    // %%% Message Handler - Read %%%
    dispatcher_.registerHandler(CLIENT_READ, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleClientRead(msg, socket);
    });
    dispatcher_.registerHandler(CLIENT_READ_CHUNK_ACK, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleClientReadChunkAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerRead(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ_ACK, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerReadAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ_START, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerReadStart(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ_CHUNK, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerReadChunk(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ_CHUNK_ACK, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerReadChunkAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_READ_END, [this](const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket) {
        handleServerReadEnd(msg, socket);
    });
    // %%% Message Handler - Read %%%

    // %%% Message Handler - Merge %%%
    dispatcher_.registerHandler(CLIENT_MERGE, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleClientMerge(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_VERSION, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeVersion(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_VERSION_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeVersionAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_MASTER, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeMaster(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_MASTER_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeMasterAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_START, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeStart(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_START_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeStartAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_CHUNK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeChunk(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_CHUNK_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeChunkAck(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_END, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeEnd(msg, socket);
    });
    dispatcher_.registerHandler(SERVER_MERGE_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleServerMergeAck(msg, socket);
    });
    // %%% Message Handler - Merge %%%
    // %%% Message Handler - Recover %%%
    dispatcher_.registerHandler(RECOVER_WRITE_START, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleRecoverWriteStart(msg, socket);
    });
    dispatcher_.registerHandler(RECOVER_START_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
        handleRecoverStartAck(msg, socket);
    });
    // dispatcher_.registerHandler(RECOVER_WRITE_SHARD, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    //     handleRecoverWriteShard(msg, socket);
    // });
    // dispatcher_.registerHandler(RECOVER_WRITE_ACK, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    //     handleRecoverWriteAck(msg, socket);
    // });
    // dispatcher_.registerHandler(RECOVER_WRITE_END, [this](const DFSMessage& msg, std::shared_ptr<tcp::socket> socket) {
    //     handleRecoverWriteEnd(msg, socket);
    // });
    
    // %%% Message Handler - Recover %%%
}

void ClientSession::start() {
    read_message();
}

void ClientSession::read_message() {
    auto self(shared_from_this());
    std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read(*socket_, *streambuf, boost::asio::transfer_at_least(1), 
        [this, self, streambuf](const boost::system::error_code& ec, std::size_t bytes_transferred) {
            if (!ec) {
                std::istream is(streambuf.get());
                if (!is) {
                    std::cerr << "Error: input stream is not in a good state." << std::endl;
                    return;
                }
                std::string request(bytes_transferred, '\0');
                is.read(&request[0], bytes_transferred);
                if (is.fail()) {
                    std::cerr << "Error: failed to read from input stream." << std::endl;
                    return;
                }
                
                process_message(request.c_str(), request.size(), socket_);
            } else {
                std::cerr << "Error reading from client: " << ec.message() << std::endl;
            }
        }
    );
}

void ClientSession::process_message(const char* data, std::size_t length, std::shared_ptr<tcp::socket> socket) {
    std::string serialized_data(data, length);
    std::istringstream iss(serialized_data);
    boost::archive::text_iarchive ia(iss);
    DFSMessage message;
    ia >> message;
    std::cout << "Received message of type: " << get_message_type(message.type) << std::endl;
    std::cout << "Received data: " << message.content << std::endl;
    dispatcher_.dispatch(message, socket);
}

std::vector<Member> ClientSession::get_route_members() {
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

void ClientSession::wait_for_server(std::shared_ptr<tcp::socket> route_socket) {
    auto self(shared_from_this());
    std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
    boost::asio::async_read(*route_socket, *streambuf, boost::asio::transfer_at_least(1), 
        [this, self, streambuf, route_socket](const boost::system::error_code& ec, std::size_t bytes_transferred) {
            if (!ec) {
                std::istream is(streambuf.get());
                if (!is) {
                    std::cerr << "Error: input stream is not in a good state." << std::endl;
                    return;
                }
                std::string request(bytes_transferred, '\0');
                is.read(&request[0], bytes_transferred);
                if (is.fail()) {
                    std::cerr << "Error: failed to read from input stream." << std::endl;
                    return;
                }
                
                process_message(request.c_str(), request.size(), route_socket);
            } else {
                std::cerr << "Error reading from client: " << ec.message() << std::endl;
            }
        }
    );
}

void ClientSession::wait_for_server_sync(std::shared_ptr<tcp::socket> route_socket) {
    std::shared_ptr<boost::asio::streambuf> streambuf = std::make_shared<boost::asio::streambuf>();
    try {
        std::size_t bytes_transferred = boost::asio::read(*route_socket, *streambuf, boost::asio::transfer_at_least(1));

        // Create an input stream from the buffer for easier extraction
        std::istream is(streambuf.get());
        if (!is) {
            std::cerr << "Error: input stream is not in a good state." << std::endl;
            return;
        }

        // Read the data into a string
        std::string request(bytes_transferred, '\0');
        is.read(&request[0], bytes_transferred);
        if (is.fail()) {
            std::cerr << "Error: failed to read from input stream." << std::endl;
            return;
        }

        // Process the received message
        process_message(request.c_str(), request.size(), route_socket);
    }
    catch (const boost::system::system_error& e) {
        std::cerr << "Error reading from server: " << e.what() << std::endl;
    }
}
