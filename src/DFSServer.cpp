#include "DFSServer.hpp"
#include <iostream>

using boost::asio::ip::tcp;

DFSServer::DFSServer(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swim_server)
    : io_context_(io_context),
      acceptor_(io_context, tcp::endpoint(tcp::v4(), port)),
      swim_server_(swim_server),
      session_id_(0),
      input_stream_(io_context, ::dup(STDIN_FILENO)), 
      member_callback_([](const std::vector<Member>&) {}), 
      join_callback_([](const Member&) {}),
      failure_callback_([](const Member&) {}) {
        swim_server_.registerMemberCallback([this](const std::vector<Member>& members) {
        this->memberCallback(members);
    });

    swim_server_.registerJoinCallback([this](const Member& member) {
        this->joinCallback(member);
    });

    swim_server_.registerFailureCallback([this](const Member& member) {
        this->failureCallback(member);
    });

    local_member_ = swim_server_.get_local_member();
    local_hash_ = SHA1(local_member_.endpoint.address().to_string() + ":" + std::to_string(local_member_.endpoint.port()));
    member_map_[local_hash_] = local_member_;

    start_accept();
    // read_input();
}


void DFSServer::start_accept() {
    std::cout << std::endl << "Accepting new connection" << std::endl;
    std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket>(io_context_);
    acceptor_.async_accept(*socket, [this, socket](const boost::system::error_code& ec) {
        if (!ec) {
            std::lock_guard<std::mutex> lock(session_id_mutex_);
            std::make_shared<ClientSession>(session_id_++, socket, local_member_, member_map_, map_mutex_, file_map_, file_map_mutex_)->start();
            std::cout << "New session ID: " << session_id_ << std::endl;
        }
        
        start_accept();
    });
}

void DFSServer::memberCallback(const std::vector<Member>& members) {
    member_map_.clear();
    for (const Member& member : members) {
        unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
        member_map_[hashed_value] = member;
    }
    
    member_callback_(members);
}

void DFSServer::joinCallback(const Member& member) {
    unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
    member_map_[hashed_value] = member;

    join_callback_(member);
}

void DFSServer::failureCallback(const Member& member) {
    unsigned int failed_hash = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));

    std::lock_guard<std::mutex> lock(map_mutex_);
    std::lock_guard<std::mutex> lock2(file_map_mutex_);

    unsigned int ori_pred_hash = get_predecessor_hash(local_hash_);
    unsigned int ori_succ_hash = get_successor_hash(local_hash_);

    // member_map_.erase(failed_hash);

    for (const auto& file_entry : file_map_) {
        const std::string& filename = file_entry.first;
        unsigned int first_route_hash = get_first_route_hash(filename);

        // Case 1: Failed node is the original successor
        if (failed_hash == ori_succ_hash) {
            if (first_route_hash == ori_pred_hash) {
                unsigned int new_succ_hash = get_successor_hash(get_successor_hash(local_hash_));
                replicate_file(filename, new_succ_hash);
            } 
            else if (first_route_hash == local_hash_) {
                unsigned int new_sec_succ_hash = get_successor_hash(get_successor_hash(get_successor_hash(local_hash_)));
                replicate_file(filename, new_sec_succ_hash);
            }
        } else if (failed_hash == ori_pred_hash) {
            if (first_route_hash == failed_hash) {
                unsigned int new_sec_succ_hash = get_successor_hash(get_successor_hash(local_hash_));
                replicate_file(filename, new_sec_succ_hash);
            }
        }
    
    }
    member_map_.erase(failed_hash);

    failure_callback_(member);
}
// Helper function to get predecessor's hash
unsigned int DFSServer::get_predecessor_hash(unsigned int cur_hash) {
    auto it = member_map_.find(cur_hash);
    if (it == member_map_.begin()) {
        return (--member_map_.end())->first;
    }
    return (--it)->first;
}

// Helper function to get successor's hash
unsigned int DFSServer::get_successor_hash(unsigned int cur_hash) {
    auto it = member_map_.find(cur_hash);
    ++it;
    if (it == member_map_.end()) {
        return member_map_.begin()->first;
    }
    return it->first;
}

// Helper function to get the first route member hash of a file
unsigned int DFSServer::get_first_route_hash(const std::string& filename) {
    unsigned int sha1_value = SHA1(filename);
    
    auto it = member_map_.upper_bound(sha1_value);
    if (it == member_map_.end()) {
        return member_map_.begin()->first;
    }
    else return it->first;

}

// Function to replicate a file to a specific node
void DFSServer::replicate_file(const std::string& filename, unsigned int target_hash) {
    std::shared_ptr<tcp::socket> socket = std::make_shared<tcp::socket>(io_context_);
    Member dest_member = member_map_[target_hash];
    std::cout << "Re-replicating to: " << dest_member.endpoint.address().to_string() + ':' + std::to_string(dest_member.endpoint.port()) << std::endl;
    std::lock_guard<std::mutex> lock(session_id_mutex_);
    std::make_shared<ClientSession>(session_id_++, socket, local_member_, member_map_, map_mutex_, file_map_, file_map_mutex_)->recoverStartWrite(dest_member, filename);
    std::cout << "New session ID: " << session_id_ << std::endl;
}

void DFSServer::process_command(const std::string& line) {
    std::string command = line.substr(0, line.find(" "));

    if (line == "join" || line == "list_self" || line == "list_mem" || line == "list_suspected" ||
        line == "enable_sus" || line == "disable_sus" || line == "status_sus" || line == "leave") {
        swim_server_.process_input(line);
    }
    else if (line == "list_mem_ids") {
        for (const auto& [key, value] : member_map_) {
            std::cout << key << ": " << value.endpoint.address().to_string() << ":" << value.endpoint.port() << " (" << value.timestamp << ")" << std::endl;
        }
    }
    else if (command == "ls") {
        std::string hydfs_file_name = line.substr(line.find(" ") + 1);
        unsigned int sha1_value = SHA1(hydfs_file_name);
        std::cout << hydfs_file_name << ": " << sha1_value << std::endl;
        
        std::vector<Member> route_members;
        int route_count = 0;
        std::lock_guard<std::mutex> lock(map_mutex_);
        auto it = member_map_.upper_bound(sha1_value);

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

        for (const auto& member : route_members) {
            unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
            std::cout << hashed_value << ": " << member.endpoint.address().to_string() << ":" << member.endpoint.port() << std::endl;
        }
    }
    else if (line == "store") {
        std::lock_guard<std::mutex> lock(file_map_mutex_);
        for (const auto& [key, value] : file_map_) {
            unsigned int sha1_value = SHA1(key);
            std::cout << sha1_value << ": " << key << std::endl;
        }
    }
    else
        std::cout << "Invalid command" << std::endl;

}

void DFSServer::registerMemberCallback(std::function<void(const std::vector<Member>&)> callback) {
    member_callback_ = callback;
}

void DFSServer::registerJoinCallback(std::function<void(const Member&)> callback) {
    join_callback_ = callback;
}

void DFSServer::registerFailureCallback(std::function<void(const Member&)> callback) {
    failure_callback_ = callback;
}


// void DFSServer::read_input() {
// boost::asio::async_read_until(input_stream_, input_buffer_, '\n',
//     [this](const boost::system::error_code& ec, std::size_t length) {
//         (void)length;
//         if (!ec) {
//             std::istream is(&input_buffer_);
//             std::string line;
//             std::getline(is, line);
//             std::string command = line.substr(0, line.find(" "));
//             if (line == "join" || line == "list_self" || line == "list_mem" || line == "list_suspected" ||
//                 line == "enable_sus" || line == "disable_sus" || line == "status_sus" || line == "leave") {
//                 swim_server_.process_input(line);
//             }
//             else if (line == "list_mem_ids") {
//                 for (const auto& [key, value] : member_map_) {
//                     std::cout << key << ": " << value.endpoint.address().to_string() << ":" << value.endpoint.port() << " (" << value.timestamp << ")" << std::endl;
//                 }
//             }
//             else if (command == "ls") {
//                 std::string hydfs_file_name = line.substr(line.find(" ") + 1);
//                 unsigned int sha1_value = SHA1(hydfs_file_name);
//                 std::cout << hydfs_file_name << ": " << sha1_value << std::endl;
                
//                 std::vector<Member> route_members;
//                 int route_count = 0;
//                 std::lock_guard<std::mutex> lock(map_mutex_);
//                 auto it = member_map_.upper_bound(sha1_value);

//                 // Select members with keys greater than the SHA1 value
//                 while (route_count < REPLICA && it != member_map_.end()) {
//                     route_members.push_back(it->second);
//                     ++it;
//                     ++route_count;
//                 }

//                 // Wrap around to the beginning of the map if needed
//                 if (route_count < REPLICA) {
//                     it = member_map_.begin();
//                     while (route_count < REPLICA && it != member_map_.end()) {
//                         route_members.push_back(it->second);
//                         ++it;
//                         ++route_count;
//                     }
//                 }

//                 for (const auto& member : route_members) {
//                     unsigned int hashed_value = SHA1(member.endpoint.address().to_string() + ":" + std::to_string(member.endpoint.port()));
//                     std::cout << hashed_value << ": " << member.endpoint.address().to_string() << ":" << member.endpoint.port() << std::endl;
//                 }
//             }
//             else if (line == "store") {
//                 std::lock_guard<std::mutex> lock(file_map_mutex_);
//                 for (const auto& [key, value] : file_map_) {
//                     unsigned int sha1_value = SHA1(key);
//                     std::cout << sha1_value << ": " << key << std::endl;
//                 }
//             }
//             else
//                 std::cout << "Invalid command" << std::endl;
//             // Schedule the next read operation
//             read_input();
//         } 
//         else {
//             std::cerr << "Input read failed: " << ec.message() << std::endl;
//         }
//     });
// }


// int main() {
//     // std::string ip_address = "192.168.0.1";
//     // int port = 8080;

//     // unsigned int hashed_value = SHA1(ip_address, port);
//     // std::cout << "Consistent hash (within 2^4): " << hashed_value << std::endl;

//     try {
//         boost::asio::io_context io_context;

//         SWIM_server swim_server(io_context, DFS_PORT);
//         DFSServer dfsServer(io_context, DFS_PORT, swim_server);

//         io_context.run();
//     } catch (std::exception& e) {
//         std::cerr << e.what() << std::endl;
//     }

//     return 0;
// }
