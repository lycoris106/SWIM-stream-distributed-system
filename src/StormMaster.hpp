#ifndef STORM_MASTER_HPP
#define STORM_MASTER_HPP

#include <boost/asio.hpp>
#include <string>
#include <map>
#include <vector>
#include <memory>
#include <thread>
#include <mutex>

#include "StormMessage.hpp"
#include "DFSServer.hpp"  
#include "DFSCommon.hpp"
#include "DFSClient.cpp"


using boost::asio::ip::tcp;

struct Connection {
    tcp::socket data_socket;    // For sending data TO the server
    tcp::socket result_socket;  // For receiving results FROM the server
    bool ack_received = false;
    bool result_end_received = false;
    std::string server_endpoint;

    Connection(boost::asio::io_context& io_context, std::string ep)
        : data_socket(io_context), 
          result_socket(io_context),
          server_endpoint(ep) {}
};

class StormMaster {
public:
    StormMaster(boost::asio::io_context& io_context, unsigned short port, DFSServer& dfsServer);
    ~StormMaster();

    void process_command(const std::string& command);

private:
    boost::asio::io_context& io_context_;
    tcp::acceptor acceptor_;
    boost::asio::posix::stream_descriptor input_stream_;
    boost::asio::streambuf input_buffer_;
    int num_tasks_;

    std::vector<Member> member_list_;
    std::mutex member_list_mutex_;
    Member local_member_;

    std::vector<std::shared_ptr<Connection>> stage1_connections_;
    std::vector<std::shared_ptr<Connection>> stage2_connections_;
    std::vector<std::shared_ptr<Connection>> connections_;
    std::mutex connections_mutex;

    std::vector<std::string> stormServers_;
    std::vector<int> dataPorts_;
    std::vector<int> resultPorts_;

    std::string op1_filename_;  // For stage 1
    std::string op2_filename_;  // For stage 2
    std::string src_file_name_;
    std::string dst_file_name_;

    std::thread result_thread;

    std::shared_ptr<DFSClient> dfs_client_;

    void memberCallback(const std::vector<Member>& members);
    void joinCallback(const Member& member);
    void failureCallback(const Member& member);

    void select_servers();
    void connect_to_servers();
    void start_reading_results(std::shared_ptr<Connection> conn);
    void handle_stage2_response(
        tcp::socket& data_socket,
        std::shared_ptr<boost::asio::streambuf> stage2_buffer,
        std::shared_ptr<Connection> conn);

    void send_start_message();
    void wait_for_acks();

    void process_file();
    void send_file_lines(std::ifstream& infile);
    void send_data_end();
    
    // void read_input();
};

#endif  // STORM_MASTER_HPP
