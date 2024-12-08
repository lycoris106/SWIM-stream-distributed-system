#ifndef DFSSERVER_HPP
#define DFSSERVER_HPP

#include <map>
#include <unordered_map>
#include <mutex>
#include "ClientSession.hpp"
#include "DFSMessage.hpp"
#include <boost/asio.hpp>

class DFSServer {
public:
    DFSServer(boost::asio::io_context& io_context, unsigned short port, SWIM_server& swim_server);

    void process_command(const std::string& line);
    void registerMemberCallback(std::function<void(const std::vector<Member>&)> callback);
    void registerJoinCallback(std::function<void(const Member&)> callback);
    void registerFailureCallback(std::function<void(const Member&)> callback);
    Member get_local_member() { return local_member_; }
private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    SWIM_server& swim_server_;
    long long session_id_;
    std::mutex session_id_mutex_;
    std::map<unsigned int, Member> member_map_;
    std::mutex map_mutex_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    std::unordered_map<std::string, FileInfo> file_map_;
    std::mutex file_map_mutex_;
    unsigned int local_hash_;
    Member local_member_;
    std::function<void(const std::vector<Member>&)> member_callback_;
    std::function<void(const Member&)> join_callback_;
    std::function<void(const Member&)> failure_callback_;

    void start_accept();
    void memberCallback(const std::vector<Member>& members);
    void joinCallback(const Member& member);
    void failureCallback(const Member& member);

    unsigned int get_predecessor_hash(unsigned int cur_hash);
    unsigned int get_successor_hash(unsigned int cur_hash);
    unsigned int get_first_route_hash(const std::string& filename);
    void replicate_file(const std::string& filename, unsigned int target_hash);

    // void read_input();
};

#endif // DFSSERVER_HPP