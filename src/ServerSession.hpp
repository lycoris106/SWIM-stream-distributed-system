#ifndef SERVER_SESSION_HPP
#define SERVER_SESSION_HPP

#include "DFSMessage.hpp"
#include "MessageDispatcher.hpp"
#include "DFSCommon.hpp"
#include <mutex>

#define REPLICA 3
#define QUORUM 2

using boost::asio::ip::tcp;

class ServerSession : public std::enable_shared_from_this<ServerSession> {
public:
    ServerSession(std::shared_ptr<tcp::socket> socket, 
                  std::map<unsigned int, Member>& member_map, std::mutex& map_mutex, 
                  std::unordered_map<std::string, FileInfo>& file_map, std::mutex& file_map_mutex);

    void start();


private:
    std::shared_ptr<tcp::socket> socket_;

    // %%% Message Handler - Read %%%
    void handleRead(const DFSMessage& msg, std::shared_ptr<boost::asio::ip::tcp::socket> socket);
    // %%% Message Handler - Read %%%
};

#endif // SERVER_SESSION_HPP
